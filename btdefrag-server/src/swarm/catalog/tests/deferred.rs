//! Exercise the same durable queue, guarded publication and restart path
//! as a real fast scan. A partially present file keeps test I/O small.
use super::*;
use crate::db::own::matching::Deferred;
use fast_scan::reconcile;
use serde_json::{Value, json};
use std::path::Path;

mod located;
mod scale;
mod targeted;

const TOPIC: [u8; 20] = [73; 20];
const MIB: i64 = 1 << 20;

async fn open(dir: &Path) -> Result<SeedCatalog> {
    Ok(SeedCatalog::new(
        OwnDb::connect(&dir.join("queue.sqlite")).await?,
        SwarmRoutes::default(),
        [0; 20],
        None,
        Arc::new(TrackerClient::new()),
    ))
}

async fn finish_background(catalog: &mut SeedCatalog) -> Result<()> {
    let job = Deferred::next(&catalog.db)
        .await?
        .context("remaining pieces must be durable")?;
    let proof = job
        .read(catalog.db.clone(), catalog.capacity.clone())
        .await?
        .confirm()
        .await?;
    catalog.publish_background((job, Ok(proof))).await?;
    assert!(Deferred::status(&catalog.db).await?.is_none());
    Ok(())
}

async fn layout(dir: &Path, matches: bool, tail: bool) -> Result<(SeedCatalog, Vec<String>)> {
    let mut catalog = open(dir).await?;
    let db = catalog.db.clone();
    let files = dir.join("files");
    std::fs::create_dir(&files)?;
    let roots = vec![files.display().to_string()];
    let data = vec![42; MIB as usize];
    let mut bytes = data.repeat(2);
    if !matches {
        bytes[MIB as usize] = 43;
    }
    std::fs::write(files.join("head"), bytes)?;
    let mut entries = vec![("head", 65)];
    if tail {
        entries.extend([("hole", 4096 - 65), ("tail", 2)]);
        std::fs::write(files.join("tail"), vec![91; 2 * MIB as usize])?;
    }
    let count = if tail { 4098 } else { 65 };
    db.upsert_torrent(
        &TOPIC,
        "existing",
        MIB,
        count * MIB,
        &[],
        &[1; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let slots = entries
        .iter()
        .enumerate()
        .map(|(index, &(path, length))| TorrentFile {
            file_index: index as i32,
            path: path.into(),
            size: length * MIB,
            disk_path: String::new(),
            is_padding: false,
        })
        .collect::<Vec<_>>();
    db.insert_torrent_files(&TOPIC, &slots).await?;
    let mut hashes = vec![sha1_hash(&data); count as usize];
    if tail {
        hashes[4096..].fill(sha1_hash(&vec![91; MIB as usize]));
    }
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    for (id, path) in &result.seen_files {
        let slot = slots
            .iter()
            .find(|slot| Path::new(&path).ends_with(&slot.path))
            .unwrap();
        db.replace_torrent_file_binding(&TOPIC, slot.file_index, *id, path, &slot.path)
            .await?;
    }
    db.mark_pieces_have(&TOPIC, &[0]).await?;
    if tail {
        db.mark_pieces_have(&TOPIC, &[4096]).await?;
    }
    let stats = reconcile(&mut catalog, result).await?;
    assert_eq!(stats.pieces_checked, 0);
    assert!(Deferred::next(&db).await?.is_some());
    Ok((catalog, roots))
}

async fn transitions() -> Result<Vec<Value>> {
    let mut events = vec![json!({"state":{"pending":false,"credited":false,"verified":false}})];
    for matches in [false, true] {
        let tmp = TempDir::new()?;
        let (mut catalog, _) = layout(tmp.path(), matches, false).await?;
        let db = catalog.db.clone();
        assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [0]);
        events.push(json!({"action":"enqueue","args":[],
            "state":{"pending":true,"credited":false,"verified":false}}));
        for current in [false, true] {
            let job = Deferred::next(&db).await?.expect("queued");
            let proof = job
                .read(db.clone(), catalog.capacity.clone())
                .await?
                .confirm()
                .await?;
            if !current {
                db.execute_raw("UPDATE torrent_pieces SET have=0 WHERE piece_index=0")
                    .await?;
            }
            let published = catalog.publish_background((job, Ok(proof))).await;
            assert_eq!(published.is_ok(), current, "{published:?}");
            if !current {
                assert!(
                    Deferred::next(&db).await?.is_none(),
                    "failed job must back off"
                );
                db.execute_raw("UPDATE deferred_piece_checks SET ready_at=0")
                    .await?;
            }
            let pending = Deferred::next(&db).await?.is_some();
            let have = db.get_have_piece_indices(&TOPIC).await?;
            let credited = have.contains(&1);
            assert_eq!(pending, !current);
            assert_eq!(credited, current && matches);
            assert_eq!(have.contains(&0), current);
            assert_eq!(
                db.get_torrent_info(&TOPIC).await?.unwrap().state,
                TorrentState::Stopped
            );
            events.push(json!({"action":"publish","args":[current,matches],
                "state":{"pending":pending,"credited":credited,"verified":current && matches}}));
        }
    }
    Ok(events)
}

#[tokio::test]
async fn deferred_checks_require_current_piece_proofs() -> Result<()> {
    transitions().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_deferred() -> Result<()> {
    crate::bep::conformance::trace_model("bep_0003_deferred", 3, transitions().await?);
    Ok(())
}

#[tokio::test]
async fn the_actor_drains_saved_and_new_work_while_scan_admission_stays_open() -> Result<()> {
    use crate::swarm::{
        command_loop::SeedingLoop,
        commands::{Command, CommandQueue},
    };
    use tokio::time::{Duration, timeout};
    let tmp = TempDir::new()?;
    let (catalog, paths) = layout(tmp.path(), true, false).await?;
    let db = catalog.db.clone();
    let (tx, rx) = CommandQueue::channel(4);
    let (events, mut changes) = tokio::sync::broadcast::channel(32);
    let actor =
        tokio::spawn(SeedingLoop::new(catalog.with_scan_workers(Some(1)), rx, events).run());
    timeout(Duration::from_secs(15), async {
        for rescan in [false, true] {
            if rescan {
                db.execute_raw("UPDATE torrent_pieces SET have=0 WHERE piece_index=1")
                    .await?;
                let (reply, result) = tokio::sync::oneshot::channel();
                let (progress_tx, _progress) = mpsc::channel(32);
                tx.send(Command::Scan {
                    paths: paths.clone(),
                    include_dotfiles: false,
                    include_paths: false,
                    fast: true,
                    progress_tx,
                    reply,
                })
                .await?;
                let scan = result.await??;
                assert!(scan.errors.is_empty(), "{:?}", scan.errors);
                assert_eq!(scan.files_skipped, 1);
            }
            while Deferred::status(&db).await?.is_some() {
                changes.recv().await?;
            }
            assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [0, 1]);
            assert_eq!(
                db.get_torrent_info(&TOPIC).await?.unwrap().state,
                TorrentState::Stopped
            );
        }
        drop(tx);
        actor.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn stale_stamps_and_removed_sources_do_not_advance_or_strand_checks() -> Result<()> {
    let tmp = TempDir::new()?;
    let (mut catalog, _) = layout(tmp.path(), true, false).await?;
    let db = catalog.db.clone();
    let job = Deferred::next(&db).await?.unwrap();
    let proof = job.read(db.clone(), catalog.capacity.clone()).await?;
    std::fs::write(tmp.path().join("files/head"), b"replaced")?;
    assert!(
        catalog
            .publish_background((job, proof.confirm().await))
            .await
            .is_err()
    );
    let work = Deferred::status(&db).await?.unwrap();
    assert_eq!((work.retrying, work.pieces_remaining), (1, 65));
    assert_eq!(db.get_have_piece_indices(&TOPIC).await?, [0]);
    db.execute_raw("UPDATE torrent_files SET disk_path=NULL")
        .await?;
    db.execute_raw("DELETE FROM torrent_memberships").await?;
    job.record(&db, false).await?;
    assert!(Deferred::status(&db).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_reopened_cursor_preserves_other_windows_and_coalesces_rescans() -> Result<()> {
    let tmp = TempDir::new()?;
    let (mut catalog, roots) = layout(tmp.path(), true, true).await?;
    let wake = Arc::new(tokio::sync::Notify::new());
    let (first, read) = catalog.background_check(wake.clone()).await;
    let work = Deferred::status(&catalog.db).await?.unwrap();
    assert_eq!(
        (work.pending, work.pieces_remaining, work.retrying),
        (1, 4098, 0)
    );
    catalog
        .publish_background((first, read?.confirm().await))
        .await?;
    assert_eq!(
        catalog.db.get_have_piece_indices(&TOPIC).await?,
        [0, 1, 4096]
    );
    drop(catalog);

    let mut catalog = open(tmp.path()).await?;
    assert_eq!(
        Deferred::status(&catalog.db)
            .await?
            .unwrap()
            .pieces_remaining,
        2
    );
    let result = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert_eq!(reconcile(&mut catalog, result).await?.pieces_checked, 0);
    let (second, read) = catalog.background_check(wake).await;
    catalog
        .publish_background((second, read?.confirm().await))
        .await?;
    assert_eq!(
        catalog.db.get_have_piece_indices(&TOPIC).await?,
        [0, 1, 4096, 4097]
    );
    assert!(Deferred::next(&catalog.db).await?.is_none());
    assert!(Deferred::status(&catalog.db).await?.is_none());
    Ok(())
}

/// Measure matching through scan completion separately from verification.
/// One identical target means exhaustive also has only one alignment to try.
/// Use --release -- --nocapture for a large, fully allocated source file.
#[tokio::test]
async fn compare_known_binding_reconciliation() -> Result<()> {
    let count = if cfg!(debug_assertions) { 65 } else { 512 };
    let length = if cfg!(debug_assertions) {
        MIB
    } else {
        16 * MIB
    };
    known_binding(count, length, false).await?;
    known_binding(count, MIB / 4, true).await
}

async fn known_binding(count: i64, length: i64, one_missing: bool) -> Result<()> {
    let pieces = count * MIB / length;
    let tmp = TempDir::new()?;
    let path = tmp.path().join("copy");
    let mut file = std::fs::File::create(&path)?;
    let mut hashes = Vec::new();
    for i in 0..pieces {
        let bytes = vec![(i % 250) as u8 + 1; length as usize];
        hashes.push(sha1_hash(&bytes));
        file.write_all(&bytes)?;
    }
    drop(file);
    let roots = [tmp.path().display().to_string()];
    let mut catalog = test_catalog().await;
    let db = catalog.db.clone();
    db.upsert_torrent(
        &TOPIC,
        "one",
        length,
        count * MIB,
        &[],
        &[1; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    db.insert_torrent_files(
        &TOPIC,
        &[TorrentFile {
            file_index: 0,
            path: "copy".into(),
            size: count * MIB,
            disk_path: String::new(),
            is_padding: false,
        }],
    )
    .await?;
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    for fast in [false, true] {
        let result = edits::register_with_mode(&mut catalog, &roots, fast).await?;
        let (id, path) = &result.seen_files[0];
        if !fast {
            db.replace_torrent_file_binding(&TOPIC, 0, *id, path, "copy")
                .await?;
        }
        db.execute_raw(if one_missing {
            "UPDATE torrent_pieces SET have=(piece_index<>1)"
        } else {
            "UPDATE torrent_pieces SET have=(piece_index=0)"
        })
        .await?;
        let start = tokio::time::Instant::now();
        let stats = reconcile(&mut catalog, result).await?;
        let foreground = start.elapsed();
        assert_eq!(stats.candidates_checked, 1);
        if fast {
            let before = db.get_have_piece_indices(&TOPIC).await?;
            assert_eq!(
                before.len(),
                if one_missing { pieces as usize - 1 } else { 1 }
            );
            assert!(!before.contains(&1));
            assert_eq!(stats.pieces_checked, 0);
            let job = Deferred::next(&db).await?.unwrap();
            let proof = job
                .read(db.clone(), catalog.capacity.clone())
                .await?
                .confirm()
                .await?;
            catalog.publish_background((job, Ok(proof))).await?;
        }
        eprintln!(
            "{count} MiB existing, one_missing={one_missing}, fast={fast}, foreground={foreground:?}, including verification={:?}",
            start.elapsed()
        );
        assert_eq!(
            db.get_have_piece_indices(&TOPIC).await?.len(),
            pieces as usize
        );
        assert!(Deferred::status(&db).await?.is_none());
    }
    Ok(())
}
