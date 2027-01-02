//! Observe real registration, restart, mirror fallback, byte ranges and
//! publication. The swarm has no tracker, DHT route or peer.
use super::*;
use axum::{
    Router,
    http::{HeaderMap, StatusCode, Uri},
    routing::get,
};
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use serde_json::{Value, json};
use std::sync::Mutex;
use tokio::{
    net::TcpListener,
    time::{Duration, timeout},
};

mod leases;

struct Mirrors {
    base: String,
    log: Arc<Mutex<Vec<(bool, u8)>>>,
    stop: CancellationToken,
}
impl Mirrors {
    async fn start(first: u8) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let log = Arc::new(Mutex::new(Vec::new()));
        let wire = log.clone();
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let router = Router::new().fallback(get(move |uri: Uri, headers: HeaderMap| {
            let initial = uri.path().starts_with("/first/");
            let part = match uri.path() {
                "/seed1" => 1,
                "/seed2" => 2,
                path if path.ends_with("/set%20%23%3F/a") => 0,
                path if path.ends_with("/set%20%23%3F/dir/f%20%232.bin") => 1,
                _ => 3,
            };
            wire.lock().unwrap().push((initial, part));
            async move {
                let range = headers.get("range").and_then(|v| v.to_str().ok());
                if uri.path().starts_with("/seed") {
                    let query = uri.query().unwrap_or_default();
                    if !query.starts_with("info_hash=") || range.is_some() {
                        return (StatusCode::BAD_REQUEST, Vec::new());
                    }
                    return match query.split_once("&piece=").map(|p| p.1) {
                        Some("0") => (StatusCode::OK, b"abcd".to_vec()),
                        Some("0&ranges=3-3") => (StatusCode::OK, b"d".to_vec()),
                        Some("1") => (StatusCode::OK, b"efgh".to_vec()),
                        _ => (StatusCode::BAD_REQUEST, Vec::new()),
                    };
                }
                let valid = matches!(
                    (part, range),
                    (0, Some("bytes=0-2")) | (1, Some("bytes=0-4"))
                );
                if !valid || uri.query() != Some("key=opaque%2Bquery") {
                    return (StatusCode::BAD_REQUEST, Vec::new());
                }
                if initial && (first == 2 || (first == 3 && part == 1)) {
                    return (StatusCode::SERVICE_UNAVAILABLE, Vec::new());
                }
                let mut body = if part == 0 {
                    b"abc".to_vec()
                } else {
                    b"defgh".to_vec()
                };
                if initial && first == 1 && part == 1 {
                    body[0] = b'X';
                }
                (StatusCode::OK, body)
            }
        }));
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .unwrap();
        });
        Ok(Self { base, log, stop })
    }

    fn metainfo(&self, padding: bool) -> Result<Vec<u8>> {
        let mut a = HashMap::from([
            (b"length".to_vec(), Int(3)),
            (b"path".to_vec(), List(vec![Bytes(b"a".to_vec())])),
        ]);
        if padding {
            a.insert(b"attr".to_vec(), Bytes(b"p".to_vec()));
        }
        let b = Dict(
            [
                (b"length".to_vec(), Int(5)),
                (
                    b"path".to_vec(),
                    List(vec![Bytes(b"dir".to_vec()), Bytes(b"f #2.bin".to_vec())]),
                ),
            ]
            .into(),
        );
        let hashes = [
            Sha1::digest(if padding { b"\0\0\0d" } else { b"abcd" }).to_vec(),
            Sha1::digest(b"efgh").to_vec(),
        ]
        .concat();
        let info = Dict(
            [
                (b"name".to_vec(), Bytes(b"set #?".to_vec())),
                (b"piece length".to_vec(), Int(4)),
                (b"files".to_vec(), List(vec![Dict(a), b])),
                (b"pieces".to_vec(), Bytes(hashes)),
            ]
            .into(),
        );
        let urls = List(
            ["first", "second"]
                .iter()
                .map(|root| Bytes(format!("{}/{root}/?key=opaque%2Bquery", self.base).into_bytes()))
                .collect(),
        );
        Ok(serde_bencode::to_bytes(&Dict(
            [(b"info".to_vec(), info), (b"url-list".to_vec(), urls)].into(),
        ))?)
    }

    fn aligned(&self, hybrid: bool) -> Result<Vec<u8>> {
        use sha2::Sha256;
        let Dict(mut meta) = serde_bencode::from_bytes(&self.metainfo(false)?)? else {
            unreachable!()
        };
        let Some(Dict(info)) = meta.get_mut(b"info".as_slice()) else {
            unreachable!()
        };
        let file = |bytes: &[u8]| {
            Dict(
                [(
                    vec![],
                    Dict(
                        [
                            (b"length".to_vec(), Int(bytes.len() as i64)),
                            (
                                b"pieces root".to_vec(),
                                Bytes(Sha256::digest(bytes).to_vec()),
                            ),
                        ]
                        .into(),
                    ),
                )]
                .into(),
            )
        };
        info.insert(b"meta version".to_vec(), Int(2));
        info.insert(b"piece length".to_vec(), Int(16384));
        info.insert(
            b"file tree".to_vec(),
            Dict(
                [
                    (b"a".to_vec(), file(b"abc")),
                    (
                        b"dir".to_vec(),
                        Dict([(b"f #2.bin".to_vec(), file(b"defgh"))].into()),
                    ),
                ]
                .into(),
            ),
        );
        if hybrid {
            let Some(List(files)) = info.get_mut(b"files".as_slice()) else {
                unreachable!()
            };
            files.insert(
                1,
                Dict(
                    [
                        (b"length".to_vec(), Int(16381)),
                        (b"attr".to_vec(), Bytes(b"p".to_vec())),
                        (
                            b"path".to_vec(),
                            List(vec![Bytes(b".pad".to_vec()), Bytes(b"16381".to_vec())]),
                        ),
                    ]
                    .into(),
                ),
            );
            let mut first = b"abc".to_vec();
            first.resize(16384, 0);
            info.insert(
                b"pieces".to_vec(),
                Bytes(
                    [
                        Sha1::digest(first).to_vec(),
                        Sha1::digest(b"defgh").to_vec(),
                    ]
                    .concat(),
                ),
            );
        } else {
            info.remove(b"files".as_slice());
            info.remove(b"pieces".as_slice());
        }
        meta.insert(b"piece layers".to_vec(), Dict(HashMap::new()));
        Ok(serde_bencode::to_bytes(&Dict(meta))?)
    }

    fn scripts(&self, padding: bool, busy: bool) -> Result<Vec<u8>> {
        let Dict(mut meta) = serde_bencode::from_bytes(&self.metainfo(padding)?)? else {
            unreachable!()
        };
        if busy {
            meta.insert(
                b"url-list".to_vec(),
                Bytes(format!("{}/first/?key=opaque%2Bquery", self.base).into_bytes()),
            );
        } else {
            meta.remove(b"url-list".as_slice());
        }
        meta.insert(
            b"httpseeds".to_vec(),
            List(
                (1..=2)
                    .map(|endpoint| Bytes(format!("{}/seed{endpoint}", self.base).into_bytes()))
                    .collect(),
            ),
        );
        Ok(serde_bencode::to_bytes(&Dict(meta))?)
    }

    async fn download(&self, raw: Vec<u8>) -> Result<Value> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("source.torrent");
        let output = temp.path().join("selected.bin");

        let meta = Metainfo::parse(&raw)?;
        let hash = meta.info_hash;
        let file_index = meta.file_metas.last().unwrap().file_index;
        std::fs::write(&path, raw)?;
        let db = OwnDb::connect_in_memory().await?;
        let mut coordinator = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [8; 20],
            std::num::NonZeroU16::new(6881),
        );
        coordinator.swarms =
            coordinator
                .swarms
                .with_webseeds(crate::bep::bep_0019::WebAccess::loopback(
                    coordinator.tracker_client.clone(),
                ));
        let source = SourceMembership {
            expected: ExpectedHash::Wire(hash),
            file_index,
            torrent_path: path.to_string_lossy().into_owned(),
        };
        let (input, _) = coordinator.sources().parse_source(source, 5).await?;
        let id = db
            .create_download(output.to_str().unwrap(), 5, &[input])
            .await?;
        std::fs::remove_file(path)?;
        let restored = coordinator.stored_source(hash, file_index).await?;
        let download = MultiSourceDownload::joined(
            id,
            output.clone(),
            5,
            db.clone(),
            CancellationToken::new(),
            vec![restored],
            &mut coordinator.swarms,
        );
        if let Ok(result) = timeout(Duration::from_secs(3), download.run()).await {
            result?;
        }
        let written = std::fs::read(&output).unwrap_or_default();
        if !written.is_empty() {
            assert_eq!(written, b"defgh");
        }
        let rows = db.get_active_downloads().await?;
        if !written.is_empty() {
            // This source has only web seeds. HTTP bytes belong to the
            // torrent, but a range response is not a seeder inventory.
            timeout(Duration::from_secs(3), async {
                loop {
                    let row = db.get_torrent_info(&hash).await?.unwrap();
                    if row.downloaded > 0 {
                        assert_eq!(row.downloaded, rows[0].bytes_downloaded);
                        assert!(row.last_download_at.is_some());
                        assert_eq!(row.last_seeder_seen_at, None);
                        assert_eq!(row.last_upload_at, None);
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await??;
        }
        let log = self.log.lock().unwrap();
        let initial = log.iter().filter(|(first, _)| *first).count();
        let fallback = initial != log.len();
        let files: Vec<_> = log
            .iter()
            .filter_map(|(first, file)| (*first != fallback).then_some(*file))
            .collect();
        Ok(
            json!({"files":files,"first_used":initial,"fallback":fallback,"written":written.len(),"downloaded":rows[0].bytes_downloaded}),
        )
    }
}
impl Drop for Mirrors {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0019_transfer() -> Result<()> {
    let mut observations = vec![json!({"state":{"files":[],"downloaded":0}})];
    for first in 0..=3 {
        for padding in [false, true] {
            let server = Mirrors::start(first).await?;
            let state = server.download(server.metainfo(padding)?).await?;
            observations.push(json!({"action":"download","args":[first,padding],"state":state}));
        }
    }
    for first in 0..=3 {
        for hybrid in [false, true] {
            let server = Mirrors::start(first).await?;
            let state = server.download(server.aligned(hybrid)?).await?;
            observations.push(json!({"action":"download","args":[first,true],"state":state}));
        }
    }
    crate::bep::conformance::trace_model("bep_0019_transfer", 19, observations);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0019_scripts() -> Result<()> {
    let mut run = vec![json!({"state":{"endpoints":[],"written":0}})];
    for busy in [false, true] {
        for padding in [false, true] {
            let server = Mirrors::start(2).await?;
            let mut state = server.download(server.scripts(padding, busy)?).await?;
            let endpoints: Vec<u8> = server
                .log
                .lock()
                .unwrap()
                .iter()
                .map(|(mirror, part)| if *mirror { 0 } else { *part })
                .collect();
            let obj = state.as_object_mut().unwrap();
            obj.remove("files");
            obj.remove("first_used");
            obj.remove("fallback");
            obj.insert("endpoints".to_owned(), json!(endpoints));
            run.push(json!({"action":"select","args":[busy,padding],"state":state}));
        }
    }
    crate::bep::conformance::trace_model("bep_0019_scripts", 19, run);
    Ok(())
}
