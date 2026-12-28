//! Same bytes and location count, varying only the number of names for
//! the edited inode. Measure durable registration, not swarm publication.
use super::*;
use crate::storage::scan::ScanProgress;
use std::path::Path;

const LOCATIONS: usize = 1024;
const ADDITIONS: usize = 512;

async fn observe(db: &OwnDb, root: &Path, case: &str, links: usize) -> Result<()> {
    let (events, mut samples) = mpsc::unbounded_channel();
    let store = FileStore::new(db.clone()).with_report(move |sample| {
        events.send(sample).unwrap();
    });
    let scan = DirectoryScan::new(store.clone()).with_workers(Some(20));
    let roots = [root.display().to_string()];
    let (progress, mut updates) = mpsc::channel(8);
    let (tx, mut rx) = mpsc::channel::<ScanBatch>(1);
    let start = Instant::now();
    let run = async {
        let result = scan.run(&roots, false, &progress, Some(tx), false).await?;
        drop(progress);
        Ok::<_, anyhow::Error>(result)
    };
    let catalog = async {
        while let Some(batch) = rx.recv().await {
            let paths = store.edit_paths(&batch.files).await?;
            let result = store
                .commit_edits(batch.files, &paths)
                .await
                .map(|(rows, _)| rows);
            let _ = batch.reply.send(result);
        }
        Ok::<_, anyhow::Error>(())
    };
    let bytes = async {
        let mut hashed = None;
        while let Some(event) = updates.recv().await {
            if let ScanProgress::Registering { rates, .. } = event {
                hashed = Some(rates.hashed);
            }
        }
        hashed.context("missing final hash sample")
    };
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let measured = async {
        let (result, (), hashed) = tokio::try_join!(run, catalog, bytes)?;
        let elapsed = start.elapsed();
        let _ = stop.send(());
        Ok::<_, anyhow::Error>((result, hashed, elapsed))
    };
    // Independent write through the real admission gate. Finish the last
    // sample even if registration completes while it is blocked.
    let controls = async {
        let mut waits = Vec::new();
        loop {
            tokio::select! {
                _=&mut stopped=>break,
                _=tokio::time::sleep(Duration::from_millis(4))=>{
                    let now=Instant::now();
                    assert!(!db.unregister_file_by_id(i64::MAX).await?);
                    waits.push(now.elapsed().as_micros());
                }
            }
        }
        Ok::<_, anyhow::Error>(waits)
    };
    let ((result, hashed, elapsed), mut waits) = tokio::try_join!(measured, controls)?;
    let result = result.reconciled().await?;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    if case == "unchanged" {
        assert_eq!((result.files_skipped, hashed), (LOCATIONS as u64, 0));
        assert_eq!(result.files_registered, 0);
    } else {
        assert_eq!(result.files_registered, ADDITIONS as u64 + 1);
        // The guarded lane consumes edited_paths inside its transaction.
        // Check the actual sibling identities below instead.
        assert_eq!(hashed, (ADDITIONS * 4096 + 9) as u64);
        let (id, _) = result
            .seen_files
            .iter()
            .find(|(_, p)| p.ends_with("/new-link"))
            .unwrap();
        assert_eq!(db.file_location_paths_for_id(*id).await?.len(), links + 1);
    }
    let mut edit_us = 0;
    let mut max_writer = 0;
    while let Ok(s) = samples.try_recv() {
        if s.stage == "edits" {
            edit_us += s.writer.as_micros();
        }
        max_writer = max_writer.max(s.writer.as_micros());
    }
    assert_eq!(edit_us > 0, case == "mixed");
    waits.sort_unstable();
    let worst = waits.last().context("no control samples")?;
    let p95 = waits[(95 * waits.len()).div_ceil(100) - 1];
    eprintln!(
        "aliases case={case} links={links} elapsed_us={} edit_us={edit_us} max_writer={max_writer} controls={} p95={p95} worst={worst}",
        elapsed.as_micros(),
        waits.len()
    );
    Ok(())
}

async fn trial(links: usize) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let db = OwnDb::connect(&tmp.path().join("catalog.db")).await?;
    let library = tmp.path().join("library");
    let incoming = tmp.path().join("incoming");
    fs::create_dir(&library)?;
    fs::create_dir(&incoming)?;
    let first = library.join("0");
    for n in 0..LOCATIONS {
        let path = library.join(n.to_string());
        if n > 0 && n < links {
            fs::hard_link(&first, path)?;
        } else {
            fs::write(path, b"old")?;
        }
    }
    let scan = DirectoryScan::new(FileStore::new(db.clone())).with_workers(Some(20));
    let (progress, _) = mpsc::channel(1);
    let (tx, _) = mpsc::channel(1);
    let initial = scan
        .run(
            &[library.display().to_string()],
            false,
            &progress,
            Some(tx),
            false,
        )
        .await?;
    let initial = initial.reconciled().await?;
    assert!(initial.errors.is_empty(), "{:?}", initial.errors);
    let parent = library.canonicalize()?;
    let mut expected = (0..LOCATIONS)
        .map(|n| parent.join(n.to_string()).display().to_string())
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(
        db.file_location_paths_for_id(initial.seen_files[0].0)
            .await?,
        expected
    );
    observe(&db, &library, "unchanged", links).await?;
    let new = incoming.join("new-link");
    fs::hard_link(first, &new)?;
    fs::write(new, b"new bytes")?;
    for i in 0..ADDITIONS {
        let mut bytes = [0u8; 4096];
        bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
        fs::write(incoming.join(i.to_string()), bytes)?;
    }
    observe(&db, &incoming, "mixed", links).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual WAL hardlink edit and unchanged rescan latency"]
async fn alias_latency() -> Result<()> {
    for links in [1, 128, LOCATIONS, LOCATIONS, 128, 1] {
        timeout(Duration::from_secs(60), trial(links)).await??;
    }
    Ok(())
}
