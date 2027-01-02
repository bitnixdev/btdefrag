use super::*;
use crate::{
    bep::{
        bep_0003::{bitfield::Bitfield, http::url_encode_bytes},
        bep_0052::metainfo::TorrentVersion,
        conformance,
    },
    storage::layout::{TorrentFile, TorrentLayout},
    swarm::{inbound::IncomingPeer, network::SwarmIdentity},
};
use serde_json::json;
use sha1::{Digest, Sha1};
use tokio::{net::TcpListener, sync::mpsc};

struct Source {
    _files: tempfile::TempDir,
    _receiver: mpsc::Receiver<IncomingPeer>,
    uploads: watch::Receiver<u64>,
    current: Option<watch::Sender<Arc<SeedView>>>,
    cancel: CancellationToken,
    service: HttpSeedOrigin,
    query: String,
}

impl Source {
    async fn open(kind: u8) -> Result<Self> {
        let info = Arc::new(match kind {
            1 => b"d7:privatei1ee".to_vec(),
            5 => b"d9:root hash20:01234567890123456789e".to_vec(),
            _ => b"d4:name3:abce".to_vec(),
        });
        let mut hash: [u8; 20] = Sha1::digest(&*info).into();
        if kind == 11 {
            hash[0] ^= 1;
        }
        let routes = if kind == 6 {
            SwarmRoutes::anonymous("127.0.0.1:1080".parse().unwrap())
        } else {
            SwarmRoutes::default()
        };
        let info = (kind != 10).then_some(info);
        let identity = SwarmIdentity::from_info(
            hash,
            TorrentVersion::V1Only,
            info.as_deref().map(Vec::as_slice),
        )?;
        let network = routes.network(identity);
        let dir = tempfile::tempdir()?;
        let mut files = Vec::new();
        for (index, bytes) in [b"abc".as_slice(), b"defgh"].iter().enumerate() {
            let name = index.to_string();
            let path = dir.path().join(&name);
            if kind != 13 {
                std::fs::write(&path, bytes)?;
            }
            files.push(TorrentFile {
                file_index: index as i32,
                path: name,
                size: bytes.len() as i64,
                disk_path: path.to_string_lossy().into_owned(),
                is_padding: false,
            });
        }
        let layout = TorrentLayout::from_resolved(hash, 8, TorrentVersion::V1Only, files);
        let available = if kind == 2 {
            Bitfield::empty(1)
        } else {
            Bitfield::complete(1)
        };
        let (current, _watch) = watch::channel(Arc::new(SeedView::measured(layout, available)?));
        let cancel = CancellationToken::new();
        let checks = PieceChecks::legacy(vec![Sha1::digest(b"abcdefgh").into()], hash);
        let (sent, uploads) = watch::channel(0);
        let http = Publication::for_swarm(
            &network,
            info.as_ref(),
            Some(Arc::new(checks)),
            kind == 4,
            &current,
            &cancel,
            sent,
        );
        let (sender, mut receiver) = mpsc::channel(1);
        routes.register_route(&network, &sender, true, http).await;
        if kind == 14 {
            receiver.close();
        }
        if kind == 3 {
            cancel.cancel();
        }
        let service = HttpSeedOrigin::new(routes, NonZeroU32::new(1).unwrap());
        Ok(Self {
            _files: dir,
            _receiver: receiver,
            uploads,
            current: (kind != 9).then_some(current),
            cancel,
            service,
            query: format!("info_hash={}&piece=0", url_encode_bytes(&hash)),
        })
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0017_service() -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut trace = vec![];
    for kind in (10..=15).chain(0..10) {
        for partial in [false, true] {
            let source = Source::open(kind).await?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!(
                "http://{}/seed?{}{}{}",
                listener.local_addr()?,
                source.query,
                if kind == 12 {
                    if partial {
                        "&ranges=1-2,6-8"
                    } else {
                        "&ranges=0-8"
                    }
                } else if partial {
                    "&ranges=4-7%2C1-2"
                } else {
                    ""
                },
                if kind == 7 { "&%70iece=2" } else { "" }
            );
            let router = source.service.router();
            let shutdown = CancellationToken::new();
            let stop = shutdown.clone();
            let server = tokio::spawn(async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(stop.cancelled_owned())
                    .await
            });
            if kind == 8 {
                let first = client.get(&url).send().await?;
                assert_eq!(first.status(), StatusCode::OK);
                first.bytes().await?;
            }
            let request = if kind == 15 {
                client.head(&url)
            } else {
                client.get(&url)
            };
            let response = request.send().await?;
            let code = response.status().as_u16();
            let body = response.bytes().await?;
            let delay = matches!(
                std::str::from_utf8(&body)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok()),
                Some(1..=8)
            );
            let payload = match body.as_ref() {
                b"abcdefgh" => 1,
                b"efghbc" => 2,
                b"" => 0,
                _ if delay => 0,
                _ => 3,
            };
            let uploaded = *source.uploads.borrow();
            let observed = json!({"code":code,"payload":payload,"delay":delay,"uploaded":uploaded});
            trace.push(if trace.is_empty() {
                json!({"state":observed})
            } else {
                json!({"action":"query","args":[kind,partial],"state":observed})
            });
            shutdown.cancel();
            server.await??;
        }
    }
    conformance::trace_model("bep_0017_service", 17, trace);
    Ok(())
}

#[test]
fn block_a_pending_read_when_the_source_is_revoked() -> Result<()> {
    // Occupy the sole disk worker. Revoke the source after authorization,
    // before the OS read returns to the HTTP handler.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;
    runtime.block_on(async {
        for cancel in [false, true] {
            let source = Source::open(0).await?;
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || wait.recv());
            let request = SeedQuery::try_from(source.query.as_str())?;
            let mut upload = Box::pin(source.service.serve(request));
            assert!(futures::poll!(&mut upload).is_pending());
            assert!(source.service.next.try_lock().is_err());
            if cancel {
                source.cancel.cancel()
            } else {
                let updates = source.current.as_ref().unwrap();
                let layout = updates.borrow().source_for(0).unwrap();
                updates.send_replace(Arc::new(SeedView::measured(
                    (*layout).clone(),
                    Bitfield::empty(1),
                )?));
            }
            release.send(())?;
            blocker.await??;
            assert!(matches!(upload.await, Err(Rejection::Missing)));
        }
        Ok(())
    })
}

#[test]
fn binary_topics_and_inclusive_bounds_survive_the_wire() -> Result<()> {
    use crate::bep::bep_0017::ByteRanges;
    let script = url::Url::parse("https://example.test/seed?token=q%2Br")?;
    for start in 0..=255u8 {
        let hash = std::array::from_fn(|n| start.wrapping_add(n as u8));
        let ranges = vec![
            49152..131072,
            180224..262144,
            0..1,
            (u32::MAX - 1)..u32::MAX,
        ];
        let sent = SeedQuery {
            hash,
            piece: u32::MAX,
            ranges: Some(ByteRanges(ranges.clone())),
        };
        let target = sent.target(&script);
        let received = SeedQuery::try_from(target.query().unwrap())?;
        assert_eq!(received.hash, hash);
        assert_eq!(received.piece, u32::MAX);
        assert_eq!(received.ranges.unwrap().0, ranges);
        assert!(
            target
                .as_str()
                .ends_with("&ranges=49152-131071,180224-262143,0-0,4294967294-4294967294")
        );
    }
    for bad in [
        "&ranges=",
        "&ranges=3-1",
        "&ranges=0-4294967295",
        "&ranges=1-2,,0-3",
        "&piece=0",
        "&piece",
        "&info_hash=",
        "&ranges=2-3&ranges=0-1",
    ] {
        let wire = format!("info_hash=abcdefghijklmnopqrst&piece=0{bad}");
        assert!(SeedQuery::try_from(wire.as_str()).is_err());
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0017_registry() -> Result<()> {
    use crate::{
        bep::bep_0052::merkle::merkle_root, db::own::OwnDb, swarm::catalog::SeedCatalog,
        torrent::Metainfo, tracker::TrackerClient,
    };
    use serde_bencode::value::Value::{Bytes, Dict, Int};
    let dir = tempfile::tempdir()?;
    let directory = dir.path().canonicalize()?;
    let path = |name: &str| directory.join(name).to_string_lossy().into_owned();
    let files = [("a", b"first".as_slice()), ("b", b"second".as_slice())];
    let mut tree = std::collections::HashMap::new();
    for (name, data) in files {
        std::fs::write(path(name), data)?;
        let leaf = Dict(
            [
                (b"length".to_vec(), Int(data.len() as i64)),
                (b"pieces root".to_vec(), Bytes(merkle_root(data).to_vec())),
            ]
            .into(),
        );
        tree.insert(name.as_bytes().to_vec(), Dict([(vec![], leaf)].into()));
    }
    let info = Dict(
        [
            (b"name".to_vec(), Bytes(b"asset".to_vec())),
            (b"meta version".to_vec(), Int(2)),
            (b"piece length".to_vec(), Int(16384)),
            (b"file tree".to_vec(), Dict(tree)),
        ]
        .into(),
    );
    let torrent = serde_bencode::to_bytes(&Dict(
        [
            (b"info".to_vec(), info),
            (b"piece layers".to_vec(), Dict(Default::default())),
        ]
        .into(),
    ))?;
    let hash = Metainfo::parse(&torrent)?.info_hash;
    std::fs::write(path("v2.torrent"), torrent)?;
    for enabled in [false, true] {
        let routes = SwarmRoutes::default();
        let mut coordinator = SeedCatalog::new(
            OwnDb::connect_in_memory().await?,
            routes.clone(),
            [8; 20],
            std::num::NonZeroU16::new(0),
            Arc::new(TrackerClient::new()),
        )
        .http_seeding(enabled);
        let service = HttpSeedOrigin::new(routes, NonZeroU32::MAX);
        let observe = || async {
            let mut visible = [false; 2];
            for (i, (_, data)) in files.iter().enumerate() {
                let query = SeedQuery {
                    hash,
                    piece: i as u32,
                    ranges: None,
                };
                visible[i] = match service.serve(query).await {
                    Ok(upload) => {
                        assert_eq!(upload.as_ref(), *data);
                        true
                    }
                    Err(Rejection::Missing) => false,
                    Err(_) => panic!("unexpected HTTP seed rejection"),
                }
            }
            json!({"first":visible[0],"second":visible[1]})
        };
        let mut trace = vec![json!({"state":observe().await})];
        let (tx, _rx) = mpsc::channel(32);
        let added = coordinator
            .add_torrent(&path("v2.torrent"), Some(directory.to_str().unwrap()), tx)
            .await?;
        assert_eq!(added.pieces_have, 2);
        trace.push(json!({"action":"publish","args":[enabled],"state":observe().await}));
        let after = coordinator.detach_paths(&hash, &[path("a")]).await?;
        assert_eq!(after.pieces_have, 1);
        trace.push(json!({"action":"detach","args":[],"state":observe().await}));
        coordinator.stop_torrent(&hash).await?;
        trace.push(json!({"action":"stop","args":[],"state":observe().await}));
        conformance::trace_model("bep_0017_registry", 17, trace);
    }
    Ok(())
}

mod publication;
