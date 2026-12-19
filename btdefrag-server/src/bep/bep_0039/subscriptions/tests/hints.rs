//! Exercise BEP 38 hints after actual RSS, signed successor and local
//! distributed-feed admission. Preserve the endpoint restrictions of BEP 39.
use super::{Publication, Publisher, Runtime, Subscription};
use crate::{
    bep::{bep_0005::node::DhtHandle, bep_0035::SigningIdentity, bep_0036, bep_0049, conformance},
    db::own::{DownloadState, OwnDb},
    storage::file_store::FileStore,
    swarm::catalog::SeedCatalog,
    torrent::Metainfo,
    tracker::TrackerClient,
};
use anyhow::{Context, Result, ensure};
use axum::{Router, http::StatusCode, routing::get};
use btdefrag_proto::btdefrag::{
    DistributedFeedRequest, ReadRssRequest, distributed_feed_request::Reference,
};
use futures::TryStreamExt;
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::{fs, os::unix::fs::MetadataExt, path::Path, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

const COLLECTION: &[u8] = b"tv\0\xff";

async fn register(db: &OwnDb, root: &Path, data: &[u8], changed: bool) -> Result<[u8; 20]> {
    let old = root.join("older.ts");
    let copy = root.join("copy.ts");
    fs::write(&old, data)?;
    fs::write(&copy, data)?;
    let info = Dict(
        [
            (b"name".to_vec(), Bytes(b"older.ts".to_vec())),
            (b"length".to_vec(), Int(data.len() as i64)),
            (b"piece length".to_vec(), Int(4)),
            (b"pieces".to_vec(), Bytes(Sha1::digest(data).to_vec())),
        ]
        .into(),
    );
    let encoded = serde_bencode::to_bytes(&Dict(
        [
            (b"info".to_vec(), info),
            (
                b"collections".to_vec(),
                List(vec![Bytes(COLLECTION.to_vec())]),
            ),
        ]
        .into(),
    ))?;
    let topic = Metainfo::parse(&encoded)?.info_hash;
    let path = root.join("old.torrent");
    fs::write(&path, encoded)?;
    let mut host = SeedCatalog::new(
        db.clone(),
        Default::default(),
        [9; 20],
        std::num::NonZeroU16::new(6881),
        Arc::new(TrackerClient::new()),
    );
    let (tx, _rx) = tokio::sync::mpsc::channel(20);
    let loaded = host
        .add_torrent(path.to_str().unwrap(), Some(root.to_str().unwrap()), tx)
        .await?;
    assert_eq!(loaded.pieces_have, 1);
    FileStore::new(db.clone()).register_file(&copy).await?;
    if changed {
        fs::write(old, vec![0xa8; data.len()])?;
    }
    Ok(topic)
}

fn envelope(encoded: &[u8], old: [u8; 20], hint: u8, forged: Option<String>) -> Result<Vec<u8>> {
    let Dict(mut values) = serde_bencode::from_bytes::<Value>(encoded)? else {
        unreachable!()
    };
    let (key, value) = match hint {
        0 => (b"similar".to_vec(), old.to_vec()),
        1 => (b"collections".to_vec(), COLLECTION.to_vec()),
        _ => (b"similar".to_vec(), old[..19].to_vec()),
    };
    values.insert(key, List(vec![Int(42), Bytes(value)]));
    if let Some(url) = forged {
        let address = Bytes(url.into_bytes());
        values.insert(b"announce".to_vec(), address.clone());
        values.insert(b"url-list".to_vec(), address.clone());
        values.insert(b"httpseeds".to_vec(), List(vec![address]));
    }
    let raw = serde_bencode::to_bytes(&Dict(values))?;
    assert_eq!(
        Metainfo::parse(encoded)?.info_dict_bytes,
        Metainfo::parse(&raw)?.info_dict_bytes
    );
    Ok(raw)
}

impl Runtime {
    async fn rss_hint(&self, bytes: Vec<u8>) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let xml = format!(
            r#"<rss version="2.0"><channel><item><enclosure type="application/x-bittorrent" url="{base}/item"/></item></channel></rss>"#
        );
        let app = Router::new()
            .route("/channel", get(move || async move { xml }))
            .route("/item", get(move || async move { bytes }));
        let source = bep_0036::Subscription::from_request(
            ReadRssRequest {
                url: format!("{base}/channel"),
                output_directory: Some(self.directory.to_str().unwrap().to_owned()),
                ..Default::default()
            },
            &TrackerClient::new(),
            Some(self.downloads.clone()),
        )?
        .loopback();
        tokio::select! {
            _=axum::serve(listener,app).into_future()=> anyhow::bail!("RSS fixture stopped early"),
            entries=source.updates().try_collect::<Vec<_>>()=>{
                let entries=entries?;
                assert_eq!(entries.len(),1);
                assert!(!entries[0].failed);
                assert_eq!(entries[0].download_ids.len(),1);
                Ok(())
            }
        }
    }

    async fn local_hint(&self, bytes: Vec<u8>) -> Result<()> {
        let path = self.directory.join("local.torrent");
        fs::write(&path, bytes)?;
        let request = DistributedFeedRequest {
            reference: Some(Reference::TorrentPath(path.to_str().unwrap().to_owned())),
            output_directory: Some(self.directory.to_str().unwrap().to_owned()),
            file_indices: vec![0],
            ..Default::default()
        };
        let mut coordinator = self.downloads.lock().await;
        let feed = coordinator
            .sources()
            .prepare_feed(request, None::<&DhtHandle>)
            .await?;
        assert_eq!(feed.apply(&mut coordinator).await?.download_ids.len(), 1);
        Ok(())
    }

    async fn observed_hint(&self, topic: [u8; 20], data: &[u8]) -> Result<serde_json::Value> {
        let related = !self.db.hinted_torrents(&topic).await?.is_empty();
        let mut status = self
            .db
            .get_active_downloads()
            .await?
            .pop()
            .context("missing feed download")?;
        if related {
            while status.state == DownloadState::Downloading {
                sleep(Duration::from_millis(5)).await;
                status = self
                    .db
                    .get_active_downloads()
                    .await?
                    .pop()
                    .context("lost feed download")?;
            }
            ensure!(
                status.state == DownloadState::Complete,
                "feed download stopped before publication"
            );
        } else {
            self.downloads
                .lock()
                .await
                .cancel_download(status.id)
                .await?;
        }
        let file = Path::new(&status.target_path);
        let published = file.exists();
        let mut donor = 0;
        if published {
            assert_eq!(fs::read(file)?, data);
            let stat = fs::symlink_metadata(file)?;
            assert!(stat.is_file());
            for (i, name) in ["older.ts", "copy.ts"].into_iter().enumerate() {
                let source = fs::symlink_metadata(self.directory.join(name))?;
                if (stat.dev(), stat.ino()) == (source.dev(), source.ino()) {
                    donor = i + 1;
                }
            }
        }
        let row = self
            .db
            .get_torrent_info(&topic)
            .await?
            .context("missing feed torrent")?;
        let injected =
            !row.tracker_url_tiers.is_empty() || !self.db.web_seeds(&topic).await?.is_empty();
        let available = !self.db.get_have_piece_indices(&topic).await?.is_empty();
        Ok(
            json!({"related":related,"published":published,"donor":donor,"network":status.bytes_downloaded,"available":available,"unsafe_endpoint":injected}),
        )
    }
}

async fn admission(
    server: &Publisher,
    owner: &SigningIdentity,
    route: u8,
    hint: u8,
    changed: bool,
) -> Result<serde_json::Value> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    let runtime = Runtime::local(&root).await?;
    let (encoded, data) = match route {
        0 => (server.edition(1, None, false)?, [1u8].as_slice()),
        1 => (server.signed(1, owner)?, [1u8].as_slice()),
        _ => (
            bep_0049::tests::torrent(Default::default())?,
            bep_0049::tests::CONTENT[0],
        ),
    };
    let old = register(&runtime.db, &root, data, changed).await?;
    let bytes = envelope(
        &encoded,
        old,
        hint,
        (route == 1).then(|| server.endpoint(7)),
    )?;
    let meta = Metainfo::parse(&bytes)?;
    if route == 1 {
        assert!(!meta.web_seeds.is_empty() && !meta.tracker_url_tiers.is_empty());
    }
    match route {
        0 => runtime.rss_hint(bytes).await?,
        1 => {
            let mut feed =
                Subscription::from_source(Publication::try_from(server.signed(0, owner)?)?)?;
            server.reply(StatusCode::OK, bytes);
            runtime.poll(&mut feed).await?;
        }
        _ => runtime.local_hint(bytes).await?,
    }
    runtime.observed_hint(meta.info_hash, data).await
}

async fn replay(route: u8) -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let mut trace = vec![json!({"state":{"published":false}})];
    for hint in 0..=2 {
        for changed in [false, true] {
            let state = timeout(
                Duration::from_secs(8),
                admission(&server, &owner, route, hint, changed),
            )
            .await??;
            trace.push(json!({"action":"admit","args":[route,hint,changed],"state":state}));
        }
    }
    conformance::trace_model("bep_0038_feeds", 38, trace);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_feeds_rss() -> Result<()> {
    replay(0).await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_feeds_signed() -> Result<()> {
    replay(1).await
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0038_feeds_local() -> Result<()> {
    replay(2).await
}
