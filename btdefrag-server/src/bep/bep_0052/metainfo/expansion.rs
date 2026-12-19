//! A repeated file needs no extra wire hashes, but registration still
//! writes its entire layer and creates one availability row per piece.
use super::*;
use crate::bep::{bep_0009::Magnet, bep_0053::FileSelection};
use serde_bencode::value::Value::{Bytes, Dict, Int};
use serde_json::json;

struct RepeatedLayer {
    info: Vec<u8>,
    root: Hash256,
    layer: Vec<u8>,
}

impl RepeatedLayer {
    const PIECES: usize = 16384;
    const LENGTH: i64 = (Self::PIECES * BLOCK_SIZE) as i64;

    fn new(copies: usize, tiny: bool) -> Result<Self> {
        // All blocks are identical, so both children of every parent
        // are identical. No expanded file or layer copies are allocated.
        let leaf = Sha256::digest([0; BLOCK_SIZE]);
        let mut root = leaf;
        for _ in 0..Self::PIECES.ilog2() {
            root = Sha256::new()
                .chain_update(root)
                .chain_update(root)
                .finalize();
        }
        let entry = |length| {
            Dict(
                [(
                    vec![],
                    Dict(
                        [
                            (b"length".to_vec(), Int(length)),
                            (b"pieces root".to_vec(), Bytes(root.to_vec())),
                        ]
                        .into(),
                    ),
                )]
                .into(),
            )
        };
        let mut files = HashMap::new();
        for i in 0..copies {
            files.insert(i.to_string().into_bytes(), entry(Self::LENGTH));
        }
        if tiny {
            // The concatenated two top children are also a legal 64-byte
            // file with this root. It never needs a layer of its own.
            files.insert(b"tiny".to_vec(), entry(64));
        }
        let info = serde_bencode::to_bytes(&Dict(
            [
                (b"file tree".to_vec(), Dict(files)),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"set".to_vec())),
                (b"piece length".to_vec(), Int(BLOCK_SIZE as i64)),
            ]
            .into(),
        ))?;
        Ok(Self {
            info,
            root: root.into(),
            layer: leaf.repeat(Self::PIECES),
        })
    }

    fn torrent(&self) -> Result<Vec<u8>> {
        let layers = Dict([(self.root.to_vec(), Bytes(self.layer.clone()))].into());
        Ok([
            b"d4:info".as_slice(),
            &self.info,
            b"12:piece layers",
            &serde_bencode::to_bytes(&layers)?,
            b"e",
        ]
        .concat())
    }

    fn magnet(&self) -> String {
        format!(
            "magnet:?xt=urn:btmh:1220{}&so=0",
            hex::encode(Sha256::digest(&self.info))
        )
    }

    fn observe(&self) -> Result<serde_json::Value> {
        let selection = FileSelection::try_from(&Magnet::try_from(self.magnet().as_str())?)?;
        let parsed = Metainfo::parse(&self.torrent()?);
        let restored = Metainfo::restore(
            &self.info,
            vec![(self.root.to_vec(), self.layer.clone())],
            vec![],
        );
        let planned = LayerPlan::for_metadata(&self.info).unwrap_or_default();
        let requests = planned.iter().flat_map(LayerPlan::requests);
        let mut selected = 0;
        let mut layers = 0u64;
        if let Ok(meta) = &parsed {
            selected = selection
                .pending(meta.file_metas.len(), &Default::default())?
                .count();
            layers = meta
                .rooted_files()
                .filter_map(|(_, _, layer)| layer.map(|bytes| bytes.len() as u64))
                .sum();
        }
        Ok(json!({
            "plans": planned.len(),
            "requested": requests.map(|r| r.bytes).sum::<usize>(),
            "parsed": parsed.is_ok(),
            "restored": restored.is_ok(),
            "selected": selected,
            "slots": parsed.as_ref().map_or(0, Metainfo::piece_count),
            "layers": layers,
        }))
    }
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0052_expansion() -> Result<()> {
    let mut observations = vec![json!({"state": RepeatedLayer::new(0, false)?.observe()?})];
    for tiny in [false, true] {
        for copies in [10000, 1, 2, 127, 128, 129] {
            let state = RepeatedLayer::new(copies, tiny)?.observe()?;
            observations.push(json!({"action":"resolve", "args":[copies, tiny], "state":state}));
        }
    }
    crate::bep::conformance::trace_model("bep_0052_expansion", 52, observations);
    Ok(())
}

#[tokio::test]
async fn one_selected_file_cannot_register_an_oversized_torrent() -> Result<()> {
    use crate::db::own::OwnDb;
    use crate::swarm::download_coordinator::{DownloadCoordinator, SourceMembership};
    use crate::tracker::TrackerClient;
    use btdefrag_proto::btdefrag::DownloadSourceMsg;
    use std::sync::Arc;

    let fixture = RepeatedLayer::new(129, false)?;
    let digest = Sha256::digest(&fixture.info);
    let hash = &digest[..20];
    let magnet = Magnet::try_from(fixture.magnet().as_str())?;
    assert!(magnet.identity().verify(&fixture.info));
    assert!(
        FileSelection::try_from(&magnet)?
            .pending(129, &Default::default())?
            .eq([0])
    );
    assert!(LayerPlan::for_metadata(&fixture.info).is_err());

    let db = OwnDb::connect_in_memory().await?;
    let coordinator = DownloadCoordinator::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [42; 20],
        6881,
    );
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("oversized.torrent");
    std::fs::write(&path, fixture.torrent()?)?;
    let source = SourceMembership::try_from(DownloadSourceMsg {
        info_hash: hex::encode(digest),
        file_index: 0,
        torrent_path: path.to_str().unwrap().to_owned(),
    })?;
    let resolver = coordinator.resolver();
    let failure = resolver
        .prepare(RepeatedLayer::LENGTH, vec![source])
        .await
        .err()
        .context("oversized source ready to register")?;
    assert!(failure.root_cause().to_string().contains("piece budget"));
    assert!(db.get_all_torrents().await?.is_empty());
    assert!(db.get_all_piece_layers(hash).await?.is_empty());
    assert!(db.get_active_downloads().await?.is_empty());
    assert_eq!(db.count_have_pieces(hash).await?, (0, 0));

    // Simulate a cached manifest from an older client. Verification must
    // also stop the magnet before registering any additional rows.
    db.upsert_torrent(
        hash,
        "set",
        BLOCK_SIZE as i64,
        RepeatedLayer::LENGTH * 129,
        &[],
        &[42; 20],
        6881,
        Some(&fixture.info),
        Some(&digest),
        TorrentVersion::V2Only,
    )
    .await?;
    db.insert_piece_layers(hash, 0, &fixture.root, &fixture.layer)
        .await?;
    let failure = resolver
        .select(&fixture.magnet())
        .await
        .err()
        .context("oversized cached magnet ready to register")?;
    assert!(failure.root_cause().to_string().contains("piece budget"));
    assert!(db.get_active_downloads().await?.is_empty());
    assert_eq!(db.get_all_piece_layers(hash).await?.len(), 1);
    assert_eq!(db.count_have_pieces(hash).await?, (0, 0));
    Ok(())
}

#[test]
fn slot_budget_admits_the_exact_limit_and_rejects_one_more_piece() -> Result<()> {
    let exact = RepeatedLayer::new(128, false)?;
    assert_eq!(LayerPlan::for_metadata(&exact.info)?.len(), 1);
    let meta = Metainfo::parse(&exact.torrent()?)?;
    assert_eq!(meta.piece_count(), 1 << 21);
    let over = RepeatedLayer::new(128, true)?;
    assert!(LayerPlan::for_metadata(&over.info).is_err());
    assert!(Metainfo::parse(&over.torrent()?).is_err());
    let shared = RepeatedLayer::new(1, true)?;
    let allowed = Metainfo::parse(&shared.torrent()?)?;
    let layers: Vec<_> = allowed
        .rooted_files()
        .map(|(_, _, layer)| layer.map(<[u8]>::len))
        .collect();
    assert_eq!(layers, [Some(shared.layer.len()), None]);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0052_empty_paths() -> Result<()> {
    let mut trace = vec![json!({"state":{"parsed":false,"restored":false}})];
    for leaves in [2, 1024] {
        let files = (0..leaves)
            .map(|i| {
                (
                    i.to_string().into_bytes(),
                    Dict([(vec![], Dict([(b"length".to_vec(), Int(0))].into()))].into()),
                )
            })
            .collect();
        let info = serde_bencode::to_bytes(&Dict(
            [
                (
                    b"file tree".to_vec(),
                    Dict([(vec![b'a'; 65536], Dict(files))].into()),
                ),
                (b"meta version".to_vec(), Int(2)),
                (b"name".to_vec(), Bytes(b"set".to_vec())),
                (b"piece length".to_vec(), Int(BLOCK_SIZE as i64)),
            ]
            .into(),
        ))?;
        let parsed = LayerPlan::for_metadata(&info).is_ok();
        let restored = Metainfo::restore(&info, vec![], vec![]).is_ok();
        trace.push(json!({"action":"empty_tree","args":[leaves],"state":{"parsed":parsed,"restored":restored}}));
    }
    crate::bep::conformance::trace_model("bep_0052_expansion", 52, trace);
    Ok(())
}
