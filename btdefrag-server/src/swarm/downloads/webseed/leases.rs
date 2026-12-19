//! Distinct BEP 53 selections resolve independent metadata envelopes.
//! Hold the first file at a fallback so both share one live swarm.
use super::*;
use tokio::sync::Notify;

struct Origin {
    base: String,
    requests: Arc<Mutex<Vec<Uri>>>,
    held: Arc<Notify>,
    stop: CancellationToken,
}

impl Origin {
    async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let held = Arc::new(Notify::new());
        let stop = CancellationToken::new();
        let (log, ready, done) = (requests.clone(), held.clone(), stop.clone());
        let app = Router::new().fallback(get(move |uri: Uri| {
            log.lock().unwrap().push(uri.clone());
            let (ready, done) = (ready.clone(), done.clone());
            async move {
                if uri.path().starts_with("/hold") {
                    ready.notify_one();
                    done.cancelled().await;
                    return (StatusCode::NOT_FOUND, "");
                }
                let script = uri
                    .query()
                    .and_then(|q| q.split('&').find_map(|part| part.strip_prefix("piece=")));
                match (script, uri.path().rsplit('/').next()) {
                    (Some("0"), _) => (StatusCode::SERVICE_UNAVAILABLE, "600"),
                    (None, Some("a")) => (StatusCode::OK, "bad!"),
                    (Some("1"), _) | (None, Some("b")) => (StatusCode::OK, "bbbb"),
                    (Some("2"), _) | (None, Some("c")) => (StatusCode::OK, "cccc"),
                    _ => (StatusCode::BAD_REQUEST, ""),
                }
            }
        }));
        let shutdown = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
                .unwrap();
        });
        Ok(Self {
            base,
            requests,
            held,
            stop,
        })
    }

    fn torrent(&self, script: bool, urls: &[&str]) -> Result<Metainfo> {
        let files = b"abc"
            .iter()
            .map(|&name| {
                Dict(
                    [
                        (b"length".to_vec(), Int(4)),
                        (b"path".to_vec(), List(vec![Bytes(vec![name])])),
                    ]
                    .into(),
                )
            })
            .collect();
        let info = Dict(
            [
                (b"name".to_vec(), Bytes(b"files".to_vec())),
                (b"piece length".to_vec(), Int(4)),
                (b"files".to_vec(), List(files)),
                (
                    b"pieces".to_vec(),
                    Bytes(b"aaaabbbbcccc".chunks(4).flat_map(Sha1::digest).collect()),
                ),
            ]
            .into(),
        );
        let key = if script { "httpseeds" } else { "url-list" };
        let hints = urls
            .iter()
            .map(|path| Bytes(format!("{}/{path}", self.base).into_bytes()))
            .collect();
        Metainfo::parse(&serde_bencode::to_bytes(&Dict(
            [
                (b"info".to_vec(), info),
                (key.as_bytes().to_vec(), List(hints)),
            ]
            .into(),
        ))?)
    }

    fn observed(&self, directory: &std::path::Path) -> Value {
        let requests = self.requests.lock().unwrap();
        let is_script = |uri: &Uri| {
            uri.query()
                .is_some_and(|query| query.contains("info_hash="))
        };
        let script = requests.first().is_some_and(is_script);
        let mut primary = 0;
        let mut other = 0;
        let mut backup = 0;
        let mut held = 0;
        for uri in requests.iter() {
            if uri.path().starts_with("/hold") {
                held += 1
            } else if uri.path().starts_with("/backup") {
                backup += 1
            } else if is_script(uri) == script
                && uri.query().is_some_and(|q| q.starts_with("token=old"))
            {
                primary += 1
            } else {
                other += 1
            }
        }
        let published = ["1-b", "2-c"]
            .iter()
            .filter(|name| directory.join(name).is_file())
            .count();
        json!({"primary":primary,"script":script,"other":other,"backup":backup,"held":held,"published":published})
    }

    async fn replay(&self, script: bool, change: u8) -> Result<Vec<Value>> {
        let dir = tempfile::tempdir()?;
        let db = OwnDb::connect_in_memory().await?;
        let meta = self.torrent(script, &["seed?token=old", "hold"])?;
        let hash = meta.info_hash;
        db.upsert_torrent(
            &hash,
            &meta.name,
            meta.piece_length,
            meta.total_size(),
            &[],
            &[1; 20],
            6881,
            Some(&meta.info_dict_bytes),
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        db.remember_web_seeds(&meta).await?;
        let client = Arc::new(TrackerClient::new());
        let mut coordinator = Downloads::new(
            db.clone(),
            client.clone(),
            Default::default(),
            [8; 20],
            std::num::NonZeroU16::new(6881),
        );
        coordinator.swarms = coordinator
            .swarms
            .with_webseeds(crate::bep::bep_0019::WebAccess::loopback(client));
        let magnet = |file| format!("magnet:?xt=urn:btih:{}&so={file}", hex::encode(hash));
        let mut trace = vec![json!({"state":self.observed(dir.path())})];
        let first = coordinator
            .sources()
            .select(&magnet(0))
            .await?
            .start(&mut coordinator, dir.path())
            .await?[0];
        self.held.notified().await;
        trace.push(json!({"action":"decline","args":[script],"state":self.observed(dir.path())}));

        // Keep the same authenticated torrent but change only the envelope.
        let hints: &[&str] = match change {
            1 => &["seed?token=new", "backup"],
            3 => &["backup"],
            _ => &["seed?token=old", "backup"],
        };
        db.remember_web_seeds(&self.torrent(script ^ (change == 2), hints)?)
            .await?;
        let second = coordinator
            .sources()
            .select(&magnet(1))
            .await?
            .start(&mut coordinator, dir.path())
            .await?[0];
        coordinator
            .active_downloads
            .remove(&second)
            .unwrap()
            .task
            .await?;
        assert_eq!(std::fs::read(dir.path().join("1-b"))?, b"bbbb");
        trace.push(json!({"action":"join","args":[change],"state":self.observed(dir.path())}));

        assert!(coordinator.cancel_download(first).await?);
        db.remember_web_seeds(&meta).await?;
        let third = coordinator
            .sources()
            .select(&magnet(2))
            .await?
            .start(&mut coordinator, dir.path())
            .await?[0];
        coordinator
            .active_downloads
            .remove(&third)
            .unwrap()
            .task
            .await?;
        assert_eq!(std::fs::read(dir.path().join("2-c"))?, b"cccc");
        trace.push(json!({"action":"fresh","args":[],"state":self.observed(dir.path())}));
        Ok(trace)
    }
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0019_leases() -> Result<()> {
    for script in [false, true] {
        for change in 0..=3 {
            let server = Origin::start().await?;
            let trace = timeout(Duration::from_secs(8), server.replay(script, change))
                .await
                .with_context(|| format!("selection stalled script={script} change={change}"))??;
            crate::bep::conformance::trace_model("bep_0019_leases", 19, trace);
        }
    }
    Ok(())
}
