use super::*;
use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::storage::{layout::TorrentFile, scan::ScanResult};
use serde_json::{Value, json};

async fn scan(db: &OwnDb, roots: &[String], fast: bool) -> Result<ScanResult> {
    let store = FileStore::new(db.clone());
    let scan = DirectoryScan::new(store.clone()).with_fast_matching(fast);
    let (tx, mut edits) = tokio::sync::mpsc::channel::<ScanBatch>(1);
    let (progress, _) = tokio::sync::mpsc::channel(1);
    let catalog = async {
        while let Some(batch) = edits.recv().await {
            batch.applying();
            let _ = batch.reply.send(store.commit_batch(batch.files).await);
        }
    };
    let (result, ()) = timeout(Duration::from_secs(60), async {
        tokio::join!(scan.run(roots, false, &progress, Some(tx), false), catalog)
    })
    .await?;
    let result = result?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    Ok(result)
}

async fn records() -> Result<Vec<Value>> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    db.execute_raw("CREATE TABLE staged (path TEXT PRIMARY KEY)")
        .await?;
    db.execute_raw(
        "CREATE TRIGGER record_staged AFTER INSERT ON scan_ready
        BEGIN INSERT INTO staged VALUES(NEW.canonical); END",
    )
    .await?;
    let topic = [63; 20];
    db.upsert_torrent(
        &topic,
        "new",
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
    db.insert_torrent_files(
        &topic,
        &[TorrentFile {
            path: "other".into(),
            file_index: 0,
            size: 4,
            disk_path: String::new(),
            is_padding: false,
        }],
    )
    .await?;
    fs::write(root.join("wanted"), b"abcd")?;
    fs::write(root.join("unrelated"), b"abc")?;
    fs::write(root.join("empty"), b"")?;
    let mut events =
        vec![json!({"state":{"reused":false,"staged":false,"queued":false,"eligible":false}})];
    for (fast, known, current) in [
        (true, false, false),
        (true, true, true),
        (false, true, true),
        (true, true, false),
    ] {
        if known && !current {
            // A new inode containing the same bytes must take the ordinary
            // registration route. It can end up at the same managed file.
            let updates = [("wanted", "abcd"), ("unrelated", "abc"), ("empty", "")];
            for (name, bytes) in updates {
                fs::write(root.join(format!("{name}.next")), bytes)?;
            }
            for (name, _) in updates {
                fs::rename(root.join(format!("{name}.next")), root.join(name))?;
            }
        }
        db.execute_raw("DELETE FROM staged").await?;
        db.execute_raw("UPDATE file_locations SET verified_at='before'")
            .await?;
        let result = scan(&db, &roots, fast).await?;
        assert_eq!(result.seen_files.len(), 3);
        assert_eq!(result.files_found, 3);
        let run = result.pending.as_ref().unwrap();
        for (id, path) in &result.seen_files {
            let wanted = path.ends_with("/wanted");
            let (staged,queued,renewed) = sqlx::query_as::<_,(bool,bool,bool)>(
                "SELECT EXISTS(SELECT 1 FROM staged WHERE path=?1),
                EXISTS(SELECT 1 FROM scan_matches WHERE run_id=?2 AND canonical=?1 AND file_id=?3),
                EXISTS(SELECT 1 FROM file_locations WHERE path=?1 AND file_id=?3 AND verified_at<>'before')"
            ).bind(path).bind(run.id).bind(id).fetch_one(&db.pool).await?;
            let eligible = fast && known && current;
            let reused = renewed && !staged;
            assert_eq!(
                (reused, staged, queued, renewed),
                (eligible, !eligible, wanted, true),
                "fast={fast} known={known} current={current} wanted={wanted}"
            );
            events.push(
                json!({"action":"observe","args":[fast,known,current,wanted],"state":{
                    "reused":reused,"staged":staged,"queued":queued,"eligible":eligible
                }}),
            );
        }
        result.reconciled().await?;
    }
    Ok(events)
}

#[tokio::test]
async fn write_failure_rolls_back_the_whole_renewal() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    fs::write(root.join("a"), b"first")?;
    fs::write(root.join("b"), b"second")?;
    scan(&db, &roots, true).await?.reconciled().await?;
    let run = db.discovery_with_mode(&roots, false, true).await?;
    let _ = run.start().1.try_collect::<Vec<_>>().await?;
    let mut rows = run.page(0, 2).await?;
    db.execute_raw("UPDATE file_locations SET verified_at='before'")
        .await?;
    db.execute_raw(
        "CREATE TRIGGER fail_renewal AFTER UPDATE OF verified_at ON file_locations
        WHEN (SELECT count(*) FROM file_locations WHERE verified_at<>'before')=2
        BEGIN SELECT RAISE(FAIL,'failed batch'); END",
    )
    .await?;
    let error = run
        .refresh_current(rows.iter_mut().collect())
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("failed batch"));
    assert!(rows.iter().all(|o| o.refreshed_id().is_none()));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM file_locations WHERE verified_at='before'"
        )
        .fetch_one(&db.pool)
        .await?,
        2
    );
    db.execute_raw("DROP TRIGGER fail_renewal").await?;
    run.refresh_current(rows.iter_mut().collect()).await?;
    assert!(rows.iter().all(|o| o.refreshed_id().is_some()));
    Ok(())
}

#[tokio::test]
async fn fast_page_handles_real_edits_and_a_retargeted_directory() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let base = temp.path().canonicalize()?;
    let root = base.join("root");
    let moved = base.join("moved");
    fs::create_dir(&root)?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    let edited = root.join("edit");
    let steady = root.join("steady");
    fs::write(&edited, b"before")?;
    fs::write(&steady, b"keep")?;
    let first = scan(&db, &roots, true).await?.reconciled().await?;
    fs::write(&edited, b"changed")?;
    fs::write(root.join("new"), b"new")?;
    let second = scan(&db, &roots, true).await?.reconciled().await?;
    assert_eq!((second.files_registered, second.files_skipped), (2, 1));
    assert_eq!(second.edited_paths, [edited.display().to_string()]);
    assert_eq!(second.seen_files.len(), 3);
    for pair in first.seen_files {
        assert_eq!(
            second.seen_files.contains(&pair),
            pair.1.ends_with("/steady")
        );
    }
    let run = db.discovery_with_mode(&roots, false, true).await?;
    let _ = run.start().1.try_collect::<Vec<_>>().await?;
    let mut rows = run.page(0, 3).await?;
    fs::rename(&root, &moved)?;
    symlink(&moved, &root)?;
    // Inodes, sizes and mtimes still match, but the canonical paths no longer do.
    run.refresh_current(rows.iter_mut().collect()).await?;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|o| o.refreshed_id().is_none()));
    Ok(())
}

#[tokio::test]
async fn exact_current_paths_refresh_without_staging_and_keep_early_matches() -> Result<()> {
    records().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_reuse() -> Result<()> {
    crate::bep::conformance::trace_model("bep_0003_reuse", 3, records().await?);
    Ok(())
}

/// Exercise both a fresh directory walk and recovery of the same completed
/// observations with the content and location indexes already populated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compare_warm_registration() -> Result<()> {
    let count = if cfg!(debug_assertions) { 151u64 } else { 8192 };
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?.join("files");
    fs::create_dir(&root)?;
    let roots = [root.display().to_string()];
    for i in 0..count {
        fs::write(root.join(i.to_string()), i.to_le_bytes())?;
    }
    let db = OwnDb::connect(&tmp.path().join("warm.sqlite")).await?;
    let initial = scan(&db, &roots, true).await?.reconciled().await?;
    assert_eq!(initial.files_registered, count);
    for fast in [false, true] {
        for resume in [false, true] {
            let start = tokio::time::Instant::now();
            let result = scan(&db, &roots, fast).await?;
            eprintln!(
                "warm paths={count}, resume={resume}, fast={fast}, elapsed={:?}",
                start.elapsed()
            );
            assert_eq!((result.files_skipped, result.files_registered), (count, 0));
            assert_eq!(result.seen_files, initial.seen_files);
            if resume {
                result.reconciled().await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn refresh_fences_a_scheduled_page_against_edits_aliases_and_replay() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    let roots = [root.display().to_string()];
    let db = OwnDb::connect_in_memory().await?;
    let store = FileStore::new(db.clone());
    let path = |i: u8| root.join(i.to_string()).display().to_string();
    for i in 0..10u8 {
        let p = root.join(i.to_string());
        fs::write(&p, [i])?;
        store.register_file(&p).await?;
    }
    fs::hard_link(path(6), path(10))?;
    store.register_file(&root.join("10")).await?;
    let run = db.discovery_with_mode(&roots, false, true).await?;
    let entries = run.start().1.try_collect::<Vec<_>>().await?;
    let mut rows = run.page(0, 11).await?;
    let mut stale = run.page(0, 11).await?;
    assert_eq!(rows.len(), 11);
    // Change one guard at a time after scheduling.
    fs::write(path(1), b"longer")?;
    sqlx::query("UPDATE scan_inputs SET generation=generation+1 WHERE path=?")
        .bind(path(2))
        .execute(&db.pool)
        .await?;
    sqlx::query("INSERT INTO scan_exclusions(run_id,path,subtree) VALUES(?,?,0)")
        .bind(run.id)
        .bind(path(3))
        .execute(&db.pool)
        .await?;
    sqlx::query("UPDATE file_locations SET mtime_ns=NULL WHERE path=?")
        .bind(path(4))
        .execute(&db.pool)
        .await?;
    sqlx::query("INSERT INTO file_locations(file_id,path,inode,device)
        SELECT a.file_id,?,b.inode,b.device FROM file_locations a,file_locations b WHERE a.path=? AND b.path=?")
        .bind(path(11)).bind(path(0)).bind(path(5)).execute(&db.pool).await?;
    let (p, _, obs) = entries
        .into_iter()
        .find(|(p, _, _)| p.ends_with("6"))
        .unwrap();
    let known = store.prepare_observed(&p, None, obs).await?;
    let receipt = *store.stage(&[known]).await?.start();
    sqlx::query(
        "INSERT INTO scan_withdrawals(receipt,path,device,inode)
        SELECT ?,?,device,inode FROM file_locations WHERE path=?",
    )
    .bind(receipt)
    .bind(path(7))
    .bind(path(8))
    .execute(&db.pool)
    .await?;
    rows.iter_mut()
        .find(|o| o.claim.path == path(9))
        .unwrap()
        .failures = 1;
    db.execute_raw("UPDATE file_locations SET verified_at='before'")
        .await?;
    run.refresh_current(rows.iter_mut().collect()).await?;
    for row in &rows {
        assert_eq!(
            row.refreshed_id().is_some(),
            row.claim.path == path(0),
            "{}",
            row.claim.path
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM file_locations WHERE verified_at<>'before'"
        )
        .fetch_one(&db.pool)
        .await?,
        1
    );
    let _new = db.discovery_with_mode(&roots, false, true).await?;
    run.refresh_current(stale.iter_mut().collect()).await?;
    assert!(stale.iter().all(|o| o.refreshed_id().is_none()));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM scan_ready")
            .fetch_one(&db.pool)
            .await?,
        1
    );
    Ok(())
}
