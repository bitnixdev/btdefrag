//! Exercise the large known-binding path from snapshot to guarded publication.
//! In release mode, keep library, candidate, layout and piece counts at
//! observed scale. Only the 1,069 candidates have real payloads. Shrink
//! 16 MiB pieces by 4096 so the fixture needs about 200 MiB of data.
use super::*;
use tokio::time::Instant;

fn sizes(count: usize, bytes: i64) -> Vec<i64> {
    let n = count as i64;
    let first = (bytes - (n - 1) * n / 2) / n;
    let mut sizes = (first..first + n).collect::<Vec<_>>();
    let adjustment = bytes - sizes.iter().sum::<i64>();
    *sizes.last_mut().unwrap() += adjustment;
    sizes
}

async fn unrelated(db: &OwnDb, count: usize) -> Result<Vec<(i64, String)>> {
    // All unrelated sizes fall below the smallest target. Any attempt
    // to stat one of these nonexistent paths would fail.
    db.execute_raw(&format!(
        "WITH RECURSIVE ids(id) AS (VALUES(1000001) UNION ALL SELECT id+1 FROM ids WHERE id<{})
         INSERT INTO managed_files(id,content_sha256,size)
         SELECT id, CAST(printf('%032x',id) AS BLOB), 1+id%8192 FROM ids",
        1000000 + count
    ))
    .await?;
    db.execute_raw(
        "INSERT INTO file_locations(file_id,path,device,inode,mtime_ns)
         SELECT id, '/unrelated/'||id, -1, id, 1 FROM managed_files WHERE id>=1000001",
    )
    .await?;
    Ok((1..=count as i64)
        .map(|i| {
            let id = 1_000_000 + i;
            (id, format!("/unrelated/{id}"))
        })
        .collect())
}

#[tokio::test]
async fn compare_large_fast_inventory() -> Result<()> {
    let (inventory, slots, pieces, known, misses, bound, length) = if cfg!(debug_assertions) {
        (
            5103usize, 84usize, 5500i64, 17usize, 20usize, 4235i64, 16384i64,
        )
    } else {
        (567585, 5907, 103242, 711, 358, 48721, 4096)
    };
    let tmp = TempDir::new()?;
    let root = tmp.path().canonicalize()?.join("copies");
    std::fs::create_dir(&root)?;
    let roots = [root.display().to_string()];
    let mut catalog = open(tmp.path()).await?.with_scan_workers(Some(4));
    let db = catalog.db.clone();
    let mut lengths = sizes(slots - known, (pieces - bound) * length);
    assert!(lengths[0] > 8192);
    // Put the known files together so their internal shared boundaries
    // are readable. No other piece can be supplied by this layout.
    let head = (slots - known) * 4 / 5;
    let start = lengths[..head].iter().sum::<i64>();
    lengths.splice(head..head, sizes(known, bound * length));
    let mut copies = std::collections::HashMap::new();
    let mut entries = Vec::new();
    for (i, size) in lengths.into_iter().enumerate() {
        let present = (head..head + known).contains(&i);
        if present || i < misses {
            let path = root.join(i.to_string());
            let byte = if present { 42 } else { 73 };
            std::fs::write(&path, vec![byte; size as usize])?;
            if present {
                copies.insert(path.display().to_string(), i);
            }
        }
        entries.push(TorrentFile {
            file_index: i as i32,
            size,
            path: format!("entry-{i}"),
            disk_path: String::new(),
            is_padding: false,
        });
    }
    db.upsert_torrent(
        &TOPIC,
        "wide",
        length,
        pieces * length,
        &[],
        &[10; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    db.insert_torrent_files(&TOPIC, &entries).await?;
    let hashes = vec![sha1_hash(&vec![42; length as usize]); pieces as usize];
    db.insert_torrent_pieces(&TOPIC, &hashes).await?;
    db.update_torrent_state(&TOPIC, TorrentState::Stopped)
        .await?;
    let first_scan = edits::register_with_mode(&mut catalog, &roots, true).await?;
    assert_eq!(first_scan.seen_files.len(), known + misses);
    for (id, path) in &first_scan.seen_files {
        if let Some(&index) = copies.get(path) {
            db.replace_torrent_file_binding(&TOPIC, index as i32, *id, path, &entries[index].path)
                .await?;
        }
    }
    let rest = unrelated(&db, inventory - known - misses).await?;
    assert_ne!(start % length, 0);
    let first = ((start + length - 1) / length) as i32;
    let after = (start / length + bound) as i32;
    let expected = (first..after).collect::<Vec<_>>();
    let mut initial = Some(first_scan);
    for warm in [false, true] {
        let mut scan = match initial.take() {
            Some(scan) => scan,
            None => edits::register_with_mode(&mut catalog, &roots, true).await?,
        };
        scan.seen_files.extend_from_slice(&rest);
        scan.seen_files.rotate_right(inventory / 2);
        assert_eq!(scan.seen_files.len(), inventory);
        let now = Instant::now();
        let stats = reconcile(&mut catalog, scan).await?;
        let foreground = now.elapsed();
        assert_eq!(stats.pieces_checked, 0);
        if warm {
            assert!(Deferred::status(&db).await?.is_none());
            assert_eq!(stats.candidates_checked, (misses + 2) as u64);
        } else {
            assert_eq!(stats.candidates_checked, (known + misses) as u64);
            assert!(db.get_have_piece_indices(&TOPIC).await?.is_empty());
            assert_eq!(
                Deferred::status(&db)
                    .await?
                    .context("queued check")?
                    .pending,
                1
            );
            finish_background(&mut catalog).await?;
        }
        eprintln!(
            "inventory={inventory} targets={slots} pieces={pieces} bound={known} warm={warm} compared={} foreground={foreground:?} total={:?}",
            stats.candidates_checked,
            now.elapsed()
        );
        assert_eq!(db.get_have_piece_indices(&TOPIC).await?, expected);
    }
    Ok(())
}
