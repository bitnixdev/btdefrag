use super::super::*;
use crate::db::own::TorrentState;
use crate::{bep::conformance::trace_model, swarm::multi_source::SourceLayout};
use serde_json::json;
use sha1::{Digest, Sha1};

fn host(db: OwnDb) -> SeedCatalog {
    SeedCatalog::new(
        db,
        SwarmRoutes::default(),
        [0; 20],
        std::num::NonZeroU16::new(0),
        Arc::new(TrackerClient::new()),
    )
}

fn torrent() -> Vec<u8> {
    let pair = |a: &[u8], b: &[u8]| Sha1::digest([a, b].concat());
    let left = pair(&Sha1::digest(b"a"), &Sha1::digest(b"b"));
    let right = pair(&Sha1::digest(b"c"), &[0; 20]);
    let root = pair(&left, &right);
    [
        b"d4:infod6:lengthi3e4:name1:a12:piece lengthi1e7:privatei1e9:root hash20:".as_slice(),
        &root,
        b"ee",
    ]
    .concat()
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0030_storage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("a");
    let catalog = dir.path().join("catalog.db");
    let source = dir.path().join("seed.torrent");
    std::fs::write(&source, torrent())?;
    std::fs::write(&path, b"axc")?;
    let meta = Metainfo::parse(&torrent())?;
    let hash = meta.info_hash;
    let Verification::Merkle(seed) = &meta.verification else {
        bail!("missing tree")
    };
    let source_layout = SourceLayout::index(&meta)?;
    let download = source_layout.select(0)?;
    assert!(!download.verifies(0, b"a"));
    let leaves = b"abc".map(|b| Sha1::digest([b]).into());
    assert!(seed.install(&leaves));
    assert!(download.verifies(0, b"a"));
    assert!(!download.verifies(1, b"x"));
    let coord = || async {
        let db = OwnDb::connect(&catalog).await?;
        Ok::<_, anyhow::Error>(host(db))
    };
    let mut events = Vec::new();
    {
        let mut initial = coord().await?;
        let (tx, _rx) = mpsc::channel(32);
        let added = initial
            .add_torrent(
                source.to_str().unwrap(),
                Some(dir.path().to_str().unwrap()),
                tx,
            )
            .await?;
        let have = initial.db.get_have_piece_indices(&hash).await?;
        events.push(json!({"state":{"have":have,"count":added.pieces_have}}));
        assert!(initial.active_swarms.is_empty());
        let row = initial.db.get_torrent_info(&hash).await?.unwrap();
        let layout = initial
            .db
            .get_torrent_layout(&hash, row.meta_version, row.piece_length)
            .await?;
        assert!(layout.files[0].disk_path.as_os_str().is_empty());
        // `add_torrent` intentionally clears unverified provisional BEP 30 bindings
        // (`clear_provisional_torrent_file_binding`). Bind the target path directly
        // to stand in for a download target or re-matched file across restarts.
        initial
            .db
            .update_torrent_file_disk_path(&hash, 0, path.to_str().unwrap())
            .await?;
    }
    // Retain only one proof, lose bytes on restart, then recover a complete seed.
    for (form, proof) in [
        (1, false),
        (3, true),
        (0, false),
        (1, false),
        (2, false),
        (3, false),
        (1, false),
        (0, false),
        (2, true),
    ] {
        let bytes = match form {
            0 => b"".as_slice(),
            1 => b"a",
            2 => b"abc",
            _ => b"axc",
        };
        std::fs::write(&path, bytes)?;
        if proof {
            let db = OwnDb::connect(&catalog).await?;
            db.save_merkle_proofs(&hash, seed, 0..=0).await?;
        }
        let current = coord().await?;
        let row = current.db.get_torrent_info(&hash).await?.unwrap();
        assert_eq!(row.meta_version, TorrentVersion::Merkle);
        let layout = current
            .db
            .get_torrent_layout(&hash, row.meta_version, row.piece_length)
            .await?;
        let count = current
            .verify_merkle(&layout, row.info_dict.as_deref(), row.piece_length)
            .await?;
        let restored = current
            .db
            .merkle_tree(&layout, row.info_dict.as_deref(), row.piece_length)
            .await?;
        let known = (0..3)
            .filter(|&i| restored.proof(i).is_ok())
            .collect::<Vec<_>>();
        let have = current.db.get_have_piece_indices(&hash).await?;
        events.push(json!({"action":"restart","args":[form,proof],"state":{
            "known":known,"have":have,"count":count,
        }}));
    }
    trace_model("bep_0030_storage", 30, events);
    Ok(())
}

#[tokio::test]
async fn bep_0030_seed_registers_repairs_and_revalidates_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("a");
    let target = dir.path().join("repaired");
    let seed = dir.path().join("seed.torrent");
    std::fs::write(&path, b"abc")?;
    std::fs::write(&target, [0; 3])?;
    std::fs::write(&seed, torrent())?;
    let hash = Metainfo::parse(&torrent())?.info_hash;
    let db = OwnDb::connect_in_memory().await?;
    let mut coord = host(db.clone());
    let (tx, _rx) = mpsc::channel(32);
    let added = coord
        .add_torrent(
            seed.to_str().unwrap(),
            Some(dir.path().to_str().unwrap()),
            tx,
        )
        .await?;
    assert_eq!(added.pieces_have, 3);
    assert!(coord.active_swarms.contains_key(&hash));
    let fill = coord.fill_file(target.to_str().unwrap(), &hash, 0).await?;
    assert!(fill.registered.is_some());
    assert_eq!(fill.pieces_filled, 3);
    assert_eq!(std::fs::read(&target)?, b"abc");
    coord.stop_torrent(&hash).await?;
    db.update_torrent_state(&hash, TorrentState::Seeding)
        .await?;
    std::fs::write(&path, b"axc")?;
    let mut resumed = host(db.clone());
    resumed.resume_seeding().await?;
    assert_eq!(db.get_have_piece_indices(&hash).await?, [0, 2]);
    assert!(resumed.active_swarms.contains_key(&hash));
    resumed.stop_torrent(&hash).await?;
    Ok(())
}
