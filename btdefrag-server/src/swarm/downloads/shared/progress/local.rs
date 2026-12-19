//! A saved BEP 30 proof and a BEP 38 hint must agree before a local
//! boundary can reduce the remaining bytes reported to the tracker.
use super::*;
use crate::{bep::bep_0030::MerkleTorrent, torrent::Verification};
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use std::{fs, os::unix::fs::MetadataExt, path::Path};

const DATA: &[u8] = b"QWETNEW\0";
fn digests(data: &[u8]) -> Vec<[u8; 20]> {
    data.chunks(4).map(|b| Sha1::digest(b).into()).collect()
}

#[derive(Clone, Copy)]
enum Catalog {
    Classic,
    Proven,
    Missing,
}

#[derive(Clone, Copy)]
enum Proof {
    Valid,
    Missing,
    WrongRoot,
}

async fn donor(db: &OwnDb, root: &Path, catalog: Catalog, intact: bool) -> Result<[u8; 20]> {
    let leaves = digests(DATA);
    let mut info = HashMap::from([
        (b"length".to_vec(), Int(8)),
        (b"name".to_vec(), Bytes(b"prior".to_vec())),
        (b"piece length".to_vec(), Int(4)),
    ]);
    if !matches!(catalog, Catalog::Classic) {
        info.insert(
            b"root hash".to_vec(),
            Bytes(Sha1::digest(leaves.concat()).to_vec()),
        );
    } else {
        info.insert(b"pieces".to_vec(), Bytes(leaves.concat()));
    }
    let meta = Metainfo::restore(&serde_bencode::to_bytes(&Dict(info))?, vec![], vec![])?;
    let hash = meta.info_hash;
    let source = DownloadSource::select(&meta, 0)?;
    let path = root.join("prior");
    fs::write(&path, DATA)?;
    let stat = fs::metadata(&path)?;
    let path = path.to_str().unwrap();
    let row = db
        .create_download(path, 8, &[source.registration(0, Some(meta))])
        .await?;
    let id = db
        .upsert_managed_file(&sha2::Sha256::digest(DATA), 8)
        .await?;
    db.upsert_file_location(id, path, stat.ino() as i64, stat.dev() as i64)
        .await?;
    db.set_download_output(row, &hash, path, id).await?;
    if matches!(catalog, Catalog::Proven) {
        let tree = MerkleTorrent::from_layout(&Sha1::digest(leaves.concat()), 4, 8)?;
        assert!(tree.install(&leaves));
        db.save_merkle_proofs(&hash, &tree, 0..=0).await?;
    }
    if !intact {
        fs::write(path, b"xxxxNEW\0")?;
    }
    Ok(hash)
}

struct Attempt {
    task: MultiSourceDownload,
    output: PathBuf,
    expected: &'static [u8],
}

impl Attempt {
    async fn run(self, wire: &mut Wire) -> Result<(bool, bool)> {
        let requested = tokio::select! {
            result=self.task.run()=>{assert!(matches!(result?,DownloadOutcome::Complete));false}
            message=async {
                loop {
                    if let PeerMessage::Request{index,..}=wire.next().await.context("lost peer")?? {
                        break Ok::<_,anyhow::Error>(index);
                    }
                }
            }=>{let _=message?;true}
        };
        if self.output.exists() {
            assert_eq!(fs::read(&self.output)?, self.expected);
        }
        Ok((requested, self.output.exists()))
    }
}

async fn exercise(catalog: Catalog, proof: Proof, intact: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let db = OwnDb::connect_in_memory().await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut tracker = LoopbackTracker::listen(listener.local_addr()?.port()).await?;
    let mut trace = vec![tracker.idle()];
    let prior = donor(&db, &root, catalog, intact).await?;
    let field = |name: &[u8], size: i64, flag: &[u8]| {
        let mut item = HashMap::from([
            (b"length".to_vec(), Int(size)),
            (b"path".to_vec(), List(vec![Bytes(name.to_vec())])),
        ]);
        if !flag.is_empty() {
            item.insert(b"attr".to_vec(), Bytes(flag.to_vec()));
        }
        if flag == b"l" {
            item.insert(b"symlink path".to_vec(), List(vec![Bytes(b"a".to_vec())]));
        }
        Dict(item)
    };
    let raw = serde_bencode::to_bytes(&Dict(
        [
            (
                b"announce".to_vec(),
                Bytes(format!("{}/active", tracker.endpoint).into_bytes()),
            ),
            (b"similar".to_vec(), List(vec![Bytes(prior.to_vec())])),
            (
                b"info".to_vec(),
                Dict(
                    [
                        (
                            b"files".to_vec(),
                            List(vec![
                                field(b"a", 1, b""),
                                field(b"b", 3, b""),
                                field(b"alias", 0, b"l"),
                                field(b"c", 3, b""),
                                field(b"_", 1, b"p"),
                            ]),
                        ),
                        (b"name".to_vec(), Bytes(b"set".to_vec())),
                        (b"piece length".to_vec(), Int(4)),
                        (
                            b"root hash".to_vec(),
                            Bytes(Sha1::digest(digests(DATA).concat()).to_vec()),
                        ),
                    ]
                    .into(),
                ),
            ),
        ]
        .into(),
    ))?;
    let meta = Metainfo::parse(&raw)?;
    let topic = meta.info_hash;
    let Verification::Merkle(_) = &meta.verification else {
        anyhow::bail!("expected Merkle torrent")
    };
    for excluded in [2, 4] {
        assert!(DownloadSource::select(&meta, excluded).is_err());
    }
    db.upsert_torrent(
        &topic,
        "set",
        4,
        8,
        &meta.tracker_url_tiers,
        &[1; 20],
        6881,
        Some(&meta.info_dict_bytes),
        None,
        TorrentVersion::Merkle,
    )
    .await?;
    if !matches!(proof, Proof::Missing) {
        let leaves = digests(if matches!(proof, Proof::Valid) {
            DATA
        } else {
            b"xxxxNEW\0"
        });
        let tree = MerkleTorrent::from_layout(&Sha1::digest(leaves.concat()), 4, 8)?;
        assert!(tree.install(&leaves));
        // A proof of the second leaf also authenticates its sibling.
        db.save_merkle_proofs(&topic, &tree, 1..=1).await?;
    }
    let path = root.join("new.torrent");
    fs::write(&path, raw)?;
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let mut tasks = Vec::new();
    let mut ready = false;
    for (file_index, name, expected) in [
        (0, "a", b"Q".as_slice()),
        (0, "again", b"Q"),
        (1, "b", b"WET"),
        (3, "c", b"NEW"),
    ] {
        let output = root.join(name);
        let size = expected.len() as i64;
        let input = SourceMembership {
            expected: ExpectedHash::Wire(topic),
            file_index,
            torrent_path: path.display().to_string(),
        };
        let job = coordinator.sources().prepare(size, vec![input]).await?;
        if tasks.is_empty() {
            ready = job.sources[0].verifies(0, b"QWET");
        }
        let id = db
            .create_download(output.to_str().unwrap(), size, &job.inputs)
            .await?;
        let task = MultiSourceDownload::joined(
            id,
            output.clone(),
            size,
            db.clone(),
            CancellationToken::new(),
            job.sources,
            &mut coordinator.swarms,
        );
        tasks.push(Attempt {
            task,
            output,
            expected,
        });
    }
    let peer = BoundaryPeer {
        listener,
        hash: topic,
        data: DATA.to_vec(),
    };
    let mut wire = peer.connect(peer.listener.accept().await?.0).await?;
    wire.send(PeerMessage::Extended {
        ext_id: 0,
        payload: b"d1:md12:Tr_hashpiecei91eee".to_vec(),
    })
    .await?;
    let mut state = tracker.observe(false).await?;
    state["ready"] = json!(ready);
    trace.push(json!({"action":"open","args":[matches!(proof,Proof::Valid),!matches!(catalog,Catalog::Missing),intact],"state":state}));
    let mut stopped = false;
    for (task, action) in tasks
        .into_iter()
        .zip(["first", "repeat_file", "neighbour", "finish"])
    {
        let (requested, published) = task.run(&mut wire).await?;
        let mut state = if action == "finish" {
            tracker.observe(true).await?
        } else {
            tracker.regular().await?
        };
        state["requested"] = json!(requested);
        state["published"] = json!(published);
        trace.push(json!({"action":action,"args":[],"state":state}));
        if requested {
            stopped = action != "finish";
            break;
        }
    }
    if stopped {
        trace.push(json!({"action":"stop","args":[],"state":tracker.observe(true).await?}));
    }
    crate::bep::conformance::trace_model("bep_0038_progress", 38, trace);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_progress() -> Result<()> {
    for catalog in [Catalog::Classic, Catalog::Proven, Catalog::Missing] {
        for (proof, intact) in [
            (Proof::Valid, true),
            (Proof::Missing, true),
            (Proof::WrongRoot, true),
            (Proof::Valid, false),
        ] {
            timeout(Duration::from_secs(20), exercise(catalog, proof, intact)).await??;
        }
    }
    Ok(())
}
