//! Real public seed registrations share a BEP 38 donor. A disk path may
//! change after registration. Check exactly which bytes leave GET /seed.
use super::*;
use crate::{
    bep::bep_0052::merkle::{BLOCK_SIZE, merkle_root},
    db::own::{OwnDb, TorrentState},
    swarm::catalog::SeedCatalog,
    torrent::Metainfo,
    tracker::TrackerClient,
};
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::Value as Observation;
use sha2::Sha256;
use std::{collections::HashMap, fs};

const A: &[u8] = b"first";
const B: &[u8] = b"second";
const EDIT: &[u8] = b"Xirst";

struct Bundle {
    envelope: Vec<u8>,
    topic: [u8; 20],
    sha1: [u8; 20],
    sha256: [u8; 20],
}

impl Bundle {
    fn new(kind: u8, similar: Option<[u8; 20]>) -> Result<Self> {
        let name = if similar.is_none() { "donor" } else { "target" };
        let mut info = HashMap::from([
            (b"name".to_vec(), Bytes(name.as_bytes().to_vec())),
            (b"piece length".to_vec(), Int(BLOCK_SIZE as i64)),
        ]);
        if kind != 1 {
            let file = |path: &str, size: usize, pad: bool| {
                let mut fields = HashMap::from([
                    (
                        b"path".to_vec(),
                        List(vec![Bytes(path.as_bytes().to_vec())]),
                    ),
                    (b"length".to_vec(), Int(size as i64)),
                ]);
                if pad {
                    fields.insert(b"attr".to_vec(), Bytes(b"p".to_vec()));
                }
                Dict(fields)
            };
            info.insert(
                b"files".to_vec(),
                List(vec![
                    file("a", A.len(), false),
                    file("pad", BLOCK_SIZE - A.len(), true),
                    file("b", B.len(), false),
                ]),
            );
            let mut padded = A.to_vec();
            padded.resize(BLOCK_SIZE, 0);
            let pieces = [Sha1::digest(padded).to_vec(), Sha1::digest(B).to_vec()].concat();
            if kind == 0 {
                info.insert(b"root hash".to_vec(), Bytes(Sha1::digest(pieces).to_vec()));
            } else {
                info.insert(b"pieces".to_vec(), Bytes(pieces));
            }
        }
        let mut meta = HashMap::<Vec<u8>, Value>::new();
        if let Some(hash) = similar {
            meta.insert(b"similar".to_vec(), List(vec![Bytes(hash.to_vec())]));
        }
        if kind == 1 || kind == 2 {
            let mut tree = HashMap::new();
            for (path, bytes) in [("a", A), ("b", B)] {
                let leaf = Dict(
                    [
                        (b"length".to_vec(), Int(bytes.len() as i64)),
                        (b"pieces root".to_vec(), Bytes(merkle_root(bytes).to_vec())),
                    ]
                    .into(),
                );
                tree.insert(path.as_bytes().to_vec(), Dict([(vec![], leaf)].into()));
            }
            info.insert(b"meta version".to_vec(), Int(2));
            info.insert(b"file tree".to_vec(), Dict(tree));
            meta.insert(b"piece layers".to_vec(), Dict(HashMap::new()));
        }
        meta.insert(b"info".to_vec(), Dict(info));
        let envelope = serde_bencode::to_bytes(&Dict(meta))?;
        let parsed = Metainfo::parse(&envelope)?;
        Ok(Self {
            topic: parsed.info_hash,
            sha1: Sha1::digest(&parsed.info_dict_bytes).into(),
            sha256: Sha256::digest(&parsed.info_dict_bytes)[..20].try_into()?,
            envelope,
        })
    }

    async fn register(&self, coord: &mut SeedCatalog, path: &str, data: &str) -> Result<u32> {
        fs::write(path, &self.envelope)?;
        let (tx, _rx) = mpsc::channel(32);
        Ok(coord.add_torrent(path, Some(data), tx).await?.pieces_have)
    }
}

struct Endpoint {
    client: reqwest::Client,
    url: String,
    stop: CancellationToken,
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl Endpoint {
    async fn start(routes: SwarmRoutes) -> Result<Self> {
        let server = HttpSeedOrigin::new(routes, NonZeroU32::MAX);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/seed", listener.local_addr()?);
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, server.router())
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .unwrap();
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self { client, url, stop })
    }

    async fn get(&self, hash: [u8; 20], query: &str) -> Result<Vec<u8>> {
        let url = format!(
            "{}?info_hash={}&piece={query}",
            self.url,
            url_encode_bytes(&hash)
        );
        let response = self.client.get(url).send().await?;
        match response.status() {
            StatusCode::OK => Ok(response.bytes().await?.to_vec()),
            StatusCode::NOT_FOUND | StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE => {
                Ok(vec![])
            }
            code => anyhow::bail!("unexpected seed status {code}"),
        }
    }
    async fn observe(&self, topic: &Bundle) -> Result<Observation> {
        let mut seen = json!({});
        for (hash, suffix) in [(topic.sha1, ""), (topic.sha256, "_v2")] {
            let first = self.get(hash, "0").await?;
            let partial = self.get(hash, "0&ranges=1-3").await?;
            let padding = self.get(hash, "0&ranges=5-8").await?;
            let second = self.get(hash, "1").await?;
            assert!(partial.is_empty() || partial == b"irs");
            assert!(padding.is_empty() || padding == [0; 4]);
            assert!(second.is_empty() || second == B);
            let tag = if first.is_empty() {
                0
            } else if first == A {
                1
            } else if first.len() == BLOCK_SIZE
                && first.starts_with(A)
                && first[A.len()..].iter().all(|&b| b == 0)
            {
                2
            } else {
                3
            };
            seen[format!("first{suffix}")] = json!(tag);
            seen[format!("partial{suffix}")] = json!(!partial.is_empty());
            seen[format!("padding{suffix}")] = json!(!padding.is_empty());
            seen[format!("second{suffix}")] = json!(!second.is_empty());
        }
        Ok(seen)
    }
}

#[tokio::test]
async fn both_http_topics_credit_only_the_ranges_served() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::write(root.join("a"), A)?;
    fs::write(root.join("b"), B)?;
    let bundle = Bundle::new(2, None)?;
    let db = OwnDb::connect_in_memory().await?;
    let routes = SwarmRoutes::default();
    let service = Endpoint::start(routes.clone()).await?;
    let mut host = SeedCatalog::new(
        db.clone(),
        routes,
        [19; 20],
        None,
        Arc::new(TrackerClient::new()),
    )
    .http_seeding(true);
    let path = root.join("donor.torrent");
    bundle
        .register(&mut host, path.to_str().unwrap(), root.to_str().unwrap())
        .await?;
    assert_eq!(service.get(bundle.sha1, "0&ranges=1-3").await?, b"irs");
    assert_eq!(service.get(bundle.sha256, "1").await?, B);
    host.stop_torrent(&bundle.topic).await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let row = db
                .get_torrent_info_by_wire_hash(&bundle.sha256)
                .await?
                .unwrap();
            if row.uploaded >= 9 {
                assert_eq!((row.uploaded, row.downloaded), (9, 0));
                assert!(row.last_upload_at.is_some());
                assert_eq!(
                    (row.last_download_at, row.last_seeder_seen_at),
                    (None, None)
                );
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0017_publication() -> Result<()> {
    let donor = Bundle::new(3, None)?;
    let mut trace = Vec::new();
    for kind in 0..=3 {
        let target = Bundle::new(kind, Some(donor.topic))?;
        for event in 0..=7 {
            let dir = tempfile::tempdir()?;
            let root = dir.path().canonicalize()?;
            let path = |name: &str| root.join(name).to_string_lossy().into_owned();
            fs::write(path("a"), A)?;
            fs::write(path("b"), B)?;
            let db = OwnDb::connect_in_memory().await?;
            let routes = SwarmRoutes::default();
            let service = Endpoint::start(routes.clone()).await?;
            let begin = || {
                SeedCatalog::new(
                    db.clone(),
                    routes.clone(),
                    [19; 20],
                    std::num::NonZeroU16::new(0),
                    Arc::new(TrackerClient::new()),
                )
                .http_seeding(true)
            };
            let mut host = begin();
            if trace.is_empty() {
                trace.push(json!({"state":service.observe(&target).await?}));
            }
            assert_eq!(
                donor
                    .register(&mut host, &path("source.torrent"), root.to_str().unwrap())
                    .await?,
                2
            );
            host.stop_torrent(&donor.topic).await?;
            if event == 1 {
                fs::write(path("a"), EDIT)?;
            }
            let added = target
                .register(&mut host, &path("target.torrent"), "")
                .await?;
            assert_eq!(db.hinted_torrents(&target.topic).await?, [donor.topic]);
            if event != 1 {
                assert_eq!(added, 2);
            }
            match event {
                2 | 6 | 7 => {
                    if event >= 6 {
                        fs::write(path("copy"), A)?;
                        host.register_file(&root.join("copy")).await?;
                        if event == 7 {
                            fs::write(path("copy"), EDIT)?;
                        }
                    }
                    host.detach_paths(&target.topic, &[path("a")]).await?;
                }
                3 => {
                    host.stop_torrent(&target.topic).await?;
                    db.update_torrent_state(&target.topic, TorrentState::Seeding)
                        .await?;
                    fs::write(path("a"), EDIT)?;
                    host = begin();
                    host.resume_seeding().await?;
                }
                4 => fs::write(path("a"), EDIT)?,
                5 => fs::rename(path("a"), path("lost"))?,
                _ => {}
            }
            let state = service.observe(&target).await?;
            trace.push(json!({"action":"inspect","args":[kind,event],"state":state}));
            if db.get_torrent_info(&target.topic).await?.unwrap().state == TorrentState::Seeding {
                host.stop_torrent(&target.topic).await?;
            }
        }
    }
    conformance::trace_model("bep_0017_publication", 17, trace);
    Ok(())
}
