//! One tracker, one controllable webseed, one real peer. Hold the initial
//! tracker reply or first HTTP payload to exercise both race orderings.
use super::*;
use axum::http::StatusCode;
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use tokio::sync::{Notify, oneshot};

const FILE: &[u8; 8] = b"abcdefgh";

struct Request(Uri, oneshot::Sender<(StatusCode, Vec<u8>)>);

impl Request {
    fn reply(self, script: bool, outcome: &str, index: usize) -> Result<()> {
        let mut bytes = if script {
            let piece = format!("piece={index}");
            ensure!(
                self.0
                    .query()
                    .unwrap_or_default()
                    .split('&')
                    .any(|field| field == piece),
                "wrong script piece"
            );
            FILE[index * 4..index * 4 + 4].to_vec()
        } else {
            FILE.to_vec()
        };
        let status = match outcome {
            "Busy" => {
                bytes = b"60".to_vec();
                StatusCode::SERVICE_UNAVAILABLE
            }
            "Corrupt" => {
                bytes[0] = 0;
                StatusCode::OK
            }
            _ => StatusCode::OK,
        };
        self.1
            .send((status, bytes))
            .map_err(|_| anyhow::anyhow!("webseed disconnected"))
    }
}

struct Sites {
    base: String,
    announces: mpsc::UnboundedReceiver<Uri>,
    web: mpsc::UnboundedReceiver<Request>,
    ack: Arc<Notify>,
    end: CancellationToken,
}

impl Drop for Sites {
    fn drop(&mut self) {
        self.end.cancel();
    }
}

impl Sites {
    async fn listen(port: u16) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let (announce, announces) = mpsc::unbounded_channel();
        let (send, web) = mpsc::unbounded_channel();
        let ack = Arc::new(Notify::new());
        let gate = ack.clone();
        let app = Router::new()
            .route(
                "/announce",
                get(move |uri: Uri| {
                    let gate = gate.clone();
                    let start = uri.query().unwrap_or_default().contains("event=started");
                    let _ = announce.send(uri);
                    async move {
                        if start {
                            gate.notified().await;
                        }
                        let mut body = b"d8:intervali1e5:peers6:\x7f\0\0\x01".to_vec();
                        body.extend(port.to_be_bytes());
                        body.push(b'e');
                        body
                    }
                }),
            )
            .fallback(get(move |uri: Uri| {
                let (reply, rx) = oneshot::channel();
                let _ = send.send(Request(uri, reply));
                async move { rx.await.unwrap_or((StatusCode::NOT_FOUND, vec![])) }
            }));
        let end = CancellationToken::new();
        let stop = end.clone();
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
                .unwrap();
        });
        Ok(Self {
            base,
            announces,
            web,
            ack,
            end,
        })
    }

    async fn observe(&mut self, terminal: bool) -> Result<Value> {
        let mut events = Vec::new();
        let mut state = json!({});
        while let Ok(Some(uri)) = timeout(Duration::from_secs(2), self.announces.recv()).await {
            let query = uri.query().context("missing announce query")?;
            let field = |key: &str| query.split('&').find_map(|value| value.strip_prefix(key));
            let downloaded = field("downloaded=").context("downloaded")?.parse::<u64>()?;
            let left = field("left=").context("left")?.parse::<u64>()?;
            let event = match field("event=") {
                Some("started") => 1,
                None => 2,
                Some("completed") => 3,
                Some("stopped") => 4,
                _ => anyhow::bail!("unexpected event"),
            };
            if !events.is_empty() {
                ensure!(
                    state["left"] == left && state["downloaded"] == downloaded,
                    "terminal counters changed"
                );
            }
            state = json!({"left":left,"downloaded":downloaded});
            events.push(event);
            if event == 4 || !terminal {
                break;
            }
        }
        state["events"] = json!(events);
        Ok(state)
    }

    fn metainfo(&self, script: bool, fallback: bool) -> Result<Vec<u8>> {
        let hashes = FILE.chunks(4).flat_map(Sha1::digest).collect();
        let info = Dict(
            [
                (b"name".to_vec(), Bytes(b"file".to_vec())),
                (b"length".to_vec(), Int(8)),
                (b"piece length".to_vec(), Int(4)),
                (b"pieces".to_vec(), Bytes(hashes)),
            ]
            .into(),
        );
        let key = if script { "httpseeds" } else { "url-list" };
        let mut urls = vec![Bytes(format!("{}/web", self.base).into_bytes())];
        if fallback {
            urls.push(Bytes(format!("{}/held", self.base).into_bytes()));
        }
        Ok(serde_bencode::to_bytes(&Dict(
            [
                (b"info".to_vec(), info),
                (
                    b"announce".to_vec(),
                    Bytes(format!("{}/announce", self.base).into_bytes()),
                ),
                (key.as_bytes().to_vec(), List(urls)),
            ]
            .into(),
        ))?)
    }
}

struct Race {
    delayed: bool,
    script: bool,
    peer_first: bool,
    outcome: &'static str,
}

impl Race {
    async fn play(self) -> Result<Vec<Value>> {
        let dir = tempfile::tempdir()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut sites = Sites::listen(listener.local_addr()?.port()).await?;
        let fallback = matches!(self.outcome, "Corrupt" | "Busy");
        let raw = sites.metainfo(self.script, fallback)?;
        let hash = Metainfo::parse(&raw)?.info_hash;
        let metainfo = dir.path().join("source.torrent");
        let target = dir.path().join("file");
        std::fs::write(&metainfo, raw)?;
        let db = OwnDb::connect_in_memory().await?;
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
        let source = SourceMembership {
            expected: ExpectedHash::Wire(hash),
            file_index: 0,
            torrent_path: metainfo.to_string_lossy().into_owned(),
        };
        let (input, source) = coordinator.sources().parse_source(source, 8).await?;
        let id = db
            .create_download(target.to_str().unwrap(), 8, &[input])
            .await?;
        let cancel = CancellationToken::new();
        let download = MultiSourceDownload::joined(
            id,
            target.clone(),
            8,
            db,
            cancel.clone(),
            vec![source],
            &mut coordinator.swarms,
        );
        let mut trace = vec![json!({"state":{"written":target.metadata().map_or(0,|m|m.len())}})];
        let task = tokio::spawn(download.run());
        let started = sites.observe(false).await?;
        trace.push(json!({"action":"start","args":[self.script,self.delayed],"state":started}));
        let web = sites.web.recv().await.context("webseed missing")?;
        let mut wire = if self.delayed {
            None
        } else {
            sites.ack.notify_one();
            let peer = BoundaryPeer {
                listener,
                hash,
                data: FILE.to_vec(),
            };
            let mut wire = peer.connect(peer.listener.accept().await?.0).await?;
            request(&mut wire, vec![(0, 4), (1, 4)]).await?;
            Some(wire)
        };
        if self.peer_first {
            wire.as_mut()
                .unwrap()
                .send(PeerMessage::Piece {
                    index: 0,
                    begin: 0,
                    data: b"abcd".to_vec(),
                })
                .await?;
            let report = sites.observe(false).await?;
            trace.push(json!({"action":"peer","args":[],"state":report}));
        }
        let mut pending = None;
        if self.outcome == "Cancel" {
            cancel.cancel();
        } else {
            web.reply(self.script, self.outcome, 0)?;
            if fallback {
                pending = Some(sites.web.recv().await.context("missing fallback")?);
                for (index, data) in FILE.chunks(4).enumerate() {
                    wire.as_mut()
                        .unwrap()
                        .send(PeerMessage::Piece {
                            index: index as u32,
                            begin: 0,
                            data: data.to_vec(),
                        })
                        .await?;
                }
            } else if self.script {
                sites
                    .web
                    .recv()
                    .await
                    .context("second script piece")?
                    .reply(true, self.outcome, 1)?;
            }
        }
        let outcome = task.await??;
        assert_eq!(
            matches!(outcome, DownloadOutcome::Cancelled),
            self.outcome == "Cancel"
        );
        if self.delayed {
            sites.ack.notify_one();
        }
        drop(pending);
        let mut terminal = sites.observe(true).await?;
        let data = std::fs::read(target).unwrap_or_default();
        if !data.is_empty() {
            assert_eq!(data, FILE);
        }
        terminal["written"] = json!(data.len());
        trace.push(json!({"action":"finish","args":[self.outcome],"state":terminal}));
        Ok(trace)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_web_progress() -> Result<()> {
    for (outcome, peer_first, delayed) in [
        ("Clean", false, false),
        ("Cancel", false, false),
        ("Busy", false, false),
        ("Corrupt", false, false),
        ("Duplicate", true, false),
        ("Cancel", true, false),
        ("Cancel", false, true),
        ("Clean", false, true),
    ] {
        for script in [false, true] {
            let case = Race {
                script,
                delayed,
                peer_first,
                outcome,
            };
            let trace = timeout(Duration::from_secs(10), case.play()).await??;
            crate::bep::conformance::trace_model("bep_0003_web_progress", 3, trace);
        }
    }
    Ok(())
}
