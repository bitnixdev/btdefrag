//! Retirement commits before any physical deletion. Exercise the real
//! foreign keys and triggers, including interrupted cleanup and reuse.
use super::*;
use crate::bep::bep_0052::metainfo::TorrentVersion;
use serde_json::{Value, json};
use tokio::time::Instant;

async fn inventory(db: &OwnDb, roots: &[String], fast: bool, count: i64) -> Result<Discovery> {
    let run = db.discovery_with_mode(roots, false, fast).await?;
    sqlx::query(
        "WITH RECURSIVE files(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM files WHERE n<?)
         INSERT INTO scan_observations(run_id,path,device,inode,size,mtime_ns)
         SELECT ?,printf('/library/collection-%d/file-%d',n/500,n),23,n,n*200,1700000000 FROM files",
    )
    .bind(count)
    .bind(run.id)
    .execute(&db.pool)
    .await?;
    assert_eq!(run.restored_totals().await?.files, count as u64);
    Ok(run)
}

async fn state(db: &OwnDb, id: i64, complete: bool) -> Result<Value> {
    let (required, resumable, rows) = sqlx::query_as::<_, (bool, bool, bool)>(
        "SELECT EXISTS(SELECT 1 FROM scan_refreshes WHERE run_id=?1),
                EXISTS(SELECT 1 FROM scan_runs WHERE id=?1 AND retired=0),
                EXISTS(SELECT 1 FROM scan_observations WHERE run_id=?1)",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await?;
    Ok(json!({"required": required, "resumable": resumable, "complete": complete, "rows": rows}))
}

async fn interrupted(fast: bool, count: i64, staged: bool) -> Result<Vec<Value>> {
    let tmp = tempfile::tempdir()?;
    let roots = [tmp.path().display().to_string()];
    let path = tmp.path().join("index.db");
    let db = OwnDb::connect(&path).await?;
    let run = inventory(&db, &roots, fast, count).await?;
    let id = run.id;
    if staged {
        sqlx::query(
            "INSERT INTO scan_ready(run_id,path,generation,canonical,hashed)
             SELECT run_id,path,1,path,0 FROM scan_observations WHERE run_id=? LIMIT 1",
        )
        .bind(id)
        .execute(&db.pool)
        .await?;
    }
    db.execute_raw(
        "CREATE TRIGGER hold_cleanup BEFORE DELETE ON scan_observations
        BEGIN SELECT RAISE(ABORT,'interrupted cleanup'); END",
    )
    .await?;
    let mut trace = vec![json!({"state": state(&db,id,false).await?})];
    let topic = [52; 20];
    db.upsert_torrent(
        &topic,
        "pending",
        16384,
        16384,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let mut tx = db.pool.begin().await?;
    let refresh = run.queue_refresh(&mut tx, topic).await?;
    tx.commit().await?;
    let deferred = fast && count > 1024 && !staged;
    let blocked = run.clone().finish().await.unwrap_err();
    assert!(blocked.to_string().contains("verification pending"));
    trace.push(
        json!({"action":"finish","args":[true,deferred,false],"state":state(&db,id,false).await?}),
    );
    refresh.acknowledge().await?;
    let result = run.clone().finish().await;
    assert_eq!(
        result.is_ok(),
        deferred,
        "fast={fast} count={count} staged={staged} {result:?}"
    );
    if let Err(error) = result {
        assert!(format!("{error:#}").contains("interrupted cleanup"));
    }
    let retired = state(&db, id, deferred).await?;
    trace.push(json!({"action":"finish","args":[false,deferred,false],"state":retired}));
    assert!(run.restored_totals().await.is_err());
    db.pool.close().await;
    let db = OwnDb::connect(&path).await?;
    assert!(db.interrupted_scans().await?.is_empty());
    assert!(db.unfinished_scans(None, None).await?.runs.is_empty());
    db.execute_raw("DROP TRIGGER hold_cleanup").await?;
    let fresh = db.discovery(&roots, false).await?;
    assert_ne!(fresh.id, id);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM scan_inputs")
            .fetch_one(&db.pool)
            .await?,
        0
    );
    trace.push(json!({"action":"reclaim","args":[],"state":state(&db,id,deferred).await?}));
    Ok(trace)
}

#[tokio::test]
async fn only_large_fast_scans_without_staged_work_defer_cleanup() -> Result<()> {
    for fast in [true, false] {
        for count in [1024, 1025] {
            for staged in [false, true] {
                interrupted(fast, count, staged).await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_retire() -> Result<()> {
    for fast in [true, false] {
        crate::bep::conformance::trace_model(
            "bep_0003_retire",
            3,
            interrupted(fast, 1025, false).await?,
        );
    }
    Ok(())
}

#[tokio::test]
async fn immediate_rescan_preserves_another_runs_shared_inputs() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect(&tmp.path().join("index.db")).await?;
    // The first seven synthetic paths have two observers. Their input
    // generations must survive both the old worker and a fresh scan.
    let root = tmp.path().display().to_string();
    let paused = inventory(&db, std::slice::from_ref(&root), false, 7).await?;
    assert!(paused.pause(paused.id, paused.lease).await?);
    db.execute_raw("UPDATE scan_inputs SET generation=77")
        .await?;
    let roots = [format!("{root}/collection")];
    let old = inventory(&db, &roots, true, 3073).await?;
    let id = old.id;
    old.finish().await?;
    let fresh = inventory(&db, &roots, true, 11).await?;
    assert_ne!(fresh.id, id);
    // Also cover a delayed worker running after the new request committed.
    db.reclaim_scan(id).await?;
    assert_eq!(fresh.page(0, 12).await?.len(), 11);
    fresh.finish().await?;
    let remaining = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM scan_inputs JOIN scan_observations USING(path)
         WHERE run_id=? AND generation=77",
    )
    .bind(paused.id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(remaining, 7);
    Ok(())
}

#[tokio::test]
async fn compare_scan_retirement() -> Result<()> {
    let count = if cfg!(debug_assertions) {
        2049
    } else {
        567_585
    };
    for fast in [false, true] {
        let tmp = tempfile::tempdir()?;
        let roots = [tmp.path().display().to_string()];
        let db = OwnDb::connect(&tmp.path().join("index.db")).await?;
        let run = inventory(&db, &roots, fast, count).await?;
        let start = Instant::now();
        let id = run.id;
        assert!(run.finish().await?.is_empty());
        let foreground = start.elapsed();
        assert!(db.interrupted_scans().await?.is_empty());
        timeout(Duration::from_secs(120), async {
            while sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM scan_runs WHERE id=?)")
                .bind(id)
                .fetch_one(&db.pool)
                .await?
            {
                assert!(fast);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        eprintln!(
            "retire={count} fast={fast} foreground={foreground:?} including cleanup={:?}",
            start.elapsed()
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM scan_inputs")
                .fetch_one(&db.pool)
                .await?,
            0
        );
    }
    Ok(())
}
