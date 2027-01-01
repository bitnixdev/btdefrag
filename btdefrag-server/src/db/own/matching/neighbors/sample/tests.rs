//! Prove that reuse avoids a second disk read only for the exact evidence.
use super::*;
use crate::storage::file_store::{FileStore, RegisterResult};
use sha1::{Digest, Sha1};
use std::collections::HashMap;

#[tokio::test]
async fn new_coverage_fences_old_jobs_and_starts_at_the_earliest_obligation() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let topic = [99; 20];
    db.upsert_torrent(
        &topic,
        "cursor",
        4,
        256,
        &[],
        &[0; 20],
        6881,
        None,
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let mut old: Option<Deferred> = None;
    for (first, earliest) in [(21, 21), (40, 21), (8, 8), (8, 8), (0, 0)] {
        Deferred::cover(&mut *db.pool.acquire().await?, &topic, first).await?;
        if let Some(stale) = old.take() {
            assert!(stale.check(&mut *db.pool.acquire().await?).await.is_err());
            stale.record(&db, true).await?;
        }
        let current = Deferred::next(&db).await?.unwrap();
        assert_eq!(current.range(64)?, earliest..64);
        old = Some(current);
    }
    Ok(())
}

#[tokio::test]
async fn only_a_current_aligned_proof_skips_reading_the_piece() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?.join("new");
    std::fs::write(&path, b"abcdefgh")?;
    let topic = [66; 20];
    let db = OwnDb::connect_in_memory().await?;
    db.upsert_torrent(
        &topic,
        "probe",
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
    db.insert_torrent_files(
        &topic,
        &[TorrentFile {
            path: "slot".into(),
            file_index: 0,
            size: 8,
            disk_path: String::new(),
            is_padding: false,
        }],
    )
    .await?;
    let digest = Sha1::digest(b"efgh").into();
    db.insert_torrent_pieces(&topic, &[Sha1::digest(b"abcd").into(), digest])
        .await?;
    let RegisterResult::Registered(id) = FileStore::new(db.clone()).register_file(&path).await?
    else {
        panic!("new file")
    };
    db.replace_torrent_file_binding(&topic, 0, id, path.to_str().unwrap(), "slot")
        .await?;
    let slot = Slot::load(&mut *db.pool.acquire().await?, &topic, 1)
        .await?
        .pop()
        .unwrap();
    let (stamp, before) = slot.stamp(None)?.unwrap();
    let sample = Sample {
        piece: 1,
        file: 0,
        file_id: id,
        location: slot.location.unwrap(),
        stamp,
        before,
        offset: 0,
        length: 4,
        digest,
    };
    let activity = MatchActivity::default();
    let capacity = IngestCapacity::configured(Some(1));
    // Return a miss for every physical read. Only the valid sample can
    // supply a positive result, and the other piece is never implied.
    for (change, expected) in [
        ("none", &[1u8][..]),
        ("digest", &[0]),
        ("change_time", &[0]),
        ("offset", &[0, 0]),
        ("size", &[0, 0]),
        ("inode", &[0, 0]),
        ("device", &[0, 0]),
        ("mtime", &[0, 0]),
        ("length", &[0, 0]),
        ("piece", &[0, 0]),
        ("location", &[0, 0]),
        ("identity", &[0, 0]),
        ("slot", &[0, 0]),
    ] {
        let mut s = sample;
        match change {
            "none" => {}
            "digest" => s.digest[0] ^= 1,
            "change_time" => s.before.1 ^= 1,
            "offset" => s.offset += 1,
            "size" => s.stamp.size += 1,
            "inode" => s.stamp.inode += 1,
            "device" => s.stamp.device += 1,
            "mtime" => s.stamp.mtime += 1,
            "length" => s.length += 1,
            "piece" => s.piece += 1,
            "location" => s.location += 1,
            "identity" => s.file_id += 1,
            "slot" => s.file += 1,
            _ => unreachable!(),
        }
        let samples = Arc::new(HashMap::from([(0, s)]));
        let proof = Neighbors::read(
            &db,
            topic,
            4,
            Scope::Final(&activity, &[0], Some(&samples)),
            |_, _, _| Ok(None),
            &capacity,
        )
        .await?
        .unwrap();
        assert_eq!(proof.have, expected, "{change}");
        assert_eq!(
            proof.pieces.resume,
            (expected.len() == 1).then_some(0),
            "{change}"
        );
    }
    Ok(())
}
