//! Exercise a shared piece with both contributors registered. A previously
//! credited bit can survive only if BOTH extents are still current.
use super::*;
use crate::storage::file_store::{FileStore, RegisterResult};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};

async fn observations() -> Result<Vec<Value>> {
    let mut trace =
        vec![json!({"state":{"reusable":false,"measured":false,"matches":false,"credited":false}})];
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let db = OwnDb::connect(&root.join("proof.sqlite")).await?;
    let store = FileStore::new(db.clone());
    let topic = [67; 20];
    let capacity = IngestCapacity::configured(Some(1));
    let activity = MatchActivity::default();
    db.upsert_torrent(
        &topic,
        "shared",
        4,
        4,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    db.update_torrent_state(&topic, TorrentState::Stopped)
        .await?;
    let files = ["left", "right"]
        .into_iter()
        .enumerate()
        .map(|(i, name)| TorrentFile {
            file_index: i as i32,
            size: 2,
            path: name.into(),
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&topic, &files).await?;
    db.insert_torrent_pieces(&topic, &[Sha1::digest(b"abcd").into()])
        .await?;
    for (slot, bytes) in files.iter().zip([b"ab", b"cd"]) {
        let path = root.join(&slot.path);
        std::fs::write(&path, bytes)?;
        let RegisterResult::Registered(id) = store.register_file(&path).await? else {
            panic!("fresh file")
        };
        db.replace_torrent_file_binding(
            &topic,
            slot.file_index,
            id,
            path.to_str().unwrap(),
            &slot.path,
        )
        .await?;
    }
    // Test the same guarded reader with a tiny layout below the normal
    // admission limit. A refusal by the reader is visible before any write.
    sqlx::query("INSERT INTO deferred_piece_checks(info_hash) VALUES(?)")
        .bind(topic.as_slice())
        .execute(&db.pool)
        .await?;
    let job = Deferred::next(&db).await?.unwrap();
    for (slot, bytes) in files.iter().zip([b"ab", b"cd"]) {
        let path = root.join(&slot.path);
        let original = root.join("saved");
        for replacement in [Some(bytes.as_slice()), Some(b"xx"), Some(b"x"), None] {
            for intact in [true, false] {
                if intact && replacement != Some(bytes.as_slice()) {
                    continue;
                }
                if !intact {
                    std::fs::rename(&path, &original)?;
                    if let Some(data) = replacement {
                        std::fs::write(&path, data)?;
                    }
                }
                let matches = intact || replacement == Some(bytes.as_slice());
                for had in [false, true] {
                    for optional in [false, true] {
                        let scope = if optional {
                            Scope::Deferred(job)
                        } else {
                            Scope::Final(&activity, &[], None)
                        };
                        sqlx::query("UPDATE torrent_pieces SET have=?")
                            .bind(had)
                            .execute(&db.pool)
                            .await?;
                        let probe = Rechecked::measure(
                            db.clone(),
                            topic,
                            capacity.clone(),
                            |_, _, _| anyhow::bail!("piece requested"),
                            scope,
                        )
                        .await;
                        let (proof, measured) = match probe {
                            Ok(Some(kept)) => (kept, false),
                            Ok(None) => panic!("layout eligible"),
                            Err(error) => {
                                assert_eq!(error.to_string(), "piece requested");
                                (
                                    Rechecked::measure(
                                        db.clone(),
                                        topic,
                                        capacity.clone(),
                                        available,
                                        scope,
                                    )
                                    .await?
                                    .unwrap(),
                                    true,
                                )
                            }
                        };
                        let reusable = optional && had && intact;
                        assert_eq!(
                            measured, !reusable,
                            "optional={optional} had={had} intact={intact}"
                        );
                        proof.publish(&db).await?;
                        let credited = db.get_have_piece_indices(&topic).await?.contains(&0);
                        assert_eq!(credited, matches);
                        trace.push(json!({"action":"check","args":[optional,had,intact,matches],"state":{
                            "reusable": reusable,"measured":measured,"matches":measured && matches,"credited":credited
                        }}));
                    }
                }
                if !intact {
                    std::fs::rename(&original, &path)?;
                }
            }
        }
    }
    // A partial path may be perfectly current while still falling short of
    // the extent needed for this piece.
    let partial = root.join("partial");
    std::fs::write(&partial, b"c")?;
    let RegisterResult::Registered(id) = store.register_file(&partial).await? else {
        panic!("new partial")
    };
    db.replace_torrent_file_binding(&topic, 1, id, partial.to_str().unwrap(), "right")
        .await?;
    db.mark_pieces_have(&topic, &[0]).await?;
    let stale = job.read(db.clone(), capacity.clone()).await?;
    assert_eq!(stale.evidence.have, [0]);
    db.execute_raw("UPDATE file_locations SET mtime_ns=NULL")
        .await?;
    assert!(stale.publish(&db).await.is_err());
    assert_eq!(db.get_have_piece_indices(&topic).await?, [0]);
    job.read(db.clone(), capacity).await?.publish(&db).await?;
    assert!(db.get_have_piece_indices(&topic).await?.is_empty());
    Ok(trace)
}

#[tokio::test]
async fn keeping_credit_requires_every_source_and_an_optional_check() -> Result<()> {
    observations().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_retained() -> Result<()> {
    crate::bep::conformance::trace_model("bep_0003_retained", 3, observations().await?);
    Ok(())
}
