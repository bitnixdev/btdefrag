//! Exercise real HTTP announces during one shared two-file peer session.
//! The URL list, bytes served, and what to cancel are the test inputs.
//! Only requests actually received by a tracker enter the Spock replay.
use super::*;
use axum::{Router, http::Uri, routing::get};
use tokio::sync::mpsc;

mod web;

mod local;

struct LoopbackTracker {
    endpoint: String,
    requests: mpsc::UnboundedReceiver<Uri>,
    end: CancellationToken,
}

impl Drop for LoopbackTracker {
    fn drop(&mut self) {
        self.end.cancel()
    }
}

impl LoopbackTracker {
    async fn listen(peer: u16) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (tx, requests) = mpsc::unbounded_channel::<Uri>();
        let end = CancellationToken::new();
        let stop = end.clone();
        let app = Router::new().fallback(get(move |uri: Uri| {
            let refused = uri.path() == "/busy";
            let _ = tx.send(uri);
            async move {
                if refused {
                    return b"d14:failure reason4:busy8:retry in5:nevere".to_vec();
                }
                let mut body = b"d8:intervali3e5:peers6:".to_vec();
                body.extend([127, 0, 0, 1]);
                body.extend(peer.to_be_bytes());
                body.push(b'e');
                body
            }
        }));
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
                .unwrap();
        });
        Ok(Self {
            endpoint,
            requests,
            end,
        })
    }

    async fn observe(&mut self, terminal: bool) -> Result<Value> {
        let mut events = Vec::new();
        let mut bytes = None;
        let mut refused = false;
        loop {
            let uri = self
                .requests
                .recv()
                .await
                .context("missing tracker request")?;
            let query = uri.query().context("missing announce query")?;
            let field = |key: &str| query.split('&').find_map(|s| s.strip_prefix(key));
            let left = field("left=").context("left missing")?.parse::<u64>()?;
            let downloaded = field("downloaded=")
                .context("downloaded missing")?
                .parse::<u64>()?;
            if let Some(pair) = bytes {
                assert_eq!(pair, (left, downloaded));
            }
            bytes = Some((left, downloaded));
            if uri.path() == "/busy" {
                ensure!(!refused, "repeated permanent refusal");
                refused = true;
                continue;
            }
            let event = match field("event=") {
                Some("started") => 1,
                None => 2,
                Some("completed") => 3,
                Some("stopped") => 4,
                unexpected => anyhow::bail!("unexpected event {unexpected:?}"),
            };
            events.push(event);
            if !terminal || event == 4 {
                return Ok(
                    json!({"events":events,"left":left,"downloaded":downloaded,"refused":refused}),
                );
            }
        }
    }

    async fn regular(&mut self) -> Result<Value> {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(4)).await;
        tokio::time::resume();
        self.observe(false).await
    }

    fn idle(&mut self) -> Value {
        let pending: Vec<_> = std::iter::from_fn(|| self.requests.try_recv().ok())
            .map(|uri| uri.to_string())
            .collect();
        json!({"state":{"events":pending}})
    }
}

async fn request(wire: &mut Wire, mut needed: Vec<(u32, u32)>) -> Result<()> {
    while !needed.is_empty() {
        if let PeerMessage::Request {
            index,
            begin,
            length,
        } = wire.next().await.context("disconnected")??
        {
            assert_eq!(begin, 0);
            let position = needed
                .iter()
                .position(|v| *v == (index, length))
                .context("unexpected piece request")?;
            needed.swap_remove(position);
        }
    }
    Ok(())
}

async fn exercise(pad: bool, private: bool, corrupt: bool, resume: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = OwnDb::connect_in_memory().await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut tracker = LoopbackTracker::listen(listener.local_addr()?.port()).await?;
    let first = if pad { b"xyz".as_slice() } else { b"xyz!" };
    let mut data = first.to_vec();
    data.resize(4, 0);
    data.extend(b"test");
    let padding = if pad {
        "d4:attr1:p6:lengthi1e4:pathl1:_ee"
    } else {
        ""
    };
    let mut info=format!("d5:filesld6:lengthi{}e4:pathl1:aee{padding}d6:lengthi4e4:pathl1:beee4:name3:set12:piece lengthi4e6:pieces40:",first.len()).into_bytes();
    for chunk in data.chunks(4) {
        info.extend(Sha1::digest(chunk));
    }
    if private {
        info.extend(b"7:privatei1e");
    }
    info.push(b'e');
    let hash: [u8; 20] = Sha1::digest(&info).into();
    let mut tiers = vec![vec![format!("{}/active", tracker.endpoint)]];
    if private {
        tiers.insert(0, vec![format!("{}/busy", tracker.endpoint)]);
    }
    db.upsert_torrent(
        &hash,
        "set",
        4,
        8,
        &tiers,
        &[1; 20],
        6881,
        Some(&info),
        None,
        TorrentVersion::V1Only,
    )
    .await?;
    let peer = BoundaryPeer {
        listener,
        hash,
        data,
    };
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let mut trace = vec![tracker.idle()];
    let ids = peer
        .select(
            &mut coordinator,
            dir.path(),
            if pad { "0,2" } else { "0-1" },
        )
        .await?;
    assert_eq!(ids.len(), 2);
    let mut wire = peer.connect(peer.listener.accept().await?.0).await?;
    let length = first.len() as u32;
    request(&mut wire, vec![(0, length), (1, 4)]).await?;
    trace.push(
        json!({"action":"open","args":[pad,false,private],"state":tracker.observe(false).await?}),
    );
    if corrupt {
        wire.send(PeerMessage::Piece {
            index: 0,
            begin: 0,
            data: vec![0; first.len()],
        })
        .await?;
        request(&mut wire, vec![(0, length)]).await?;
        trace.push(json!({"action":"corrupt","args":[],"state":tracker.regular().await?}));
    }
    wire.send(PeerMessage::Piece {
        index: 0,
        begin: 0,
        data: first.to_vec(),
    })
    .await?;
    assert!(
        !coordinator
            .active_downloads
            .remove(&ids[0])
            .unwrap()
            .task
            .await?
    );
    assert_eq!(std::fs::read(dir.path().join("0-a"))?, first);
    trace.push(json!({"action":"verify","args":[],"state":tracker.regular().await?}));
    if resume {
        assert!(coordinator.cancel_download(ids[1]).await?);
        trace.push(json!({"action":"stop","args":[],"state":tracker.observe(true).await?}));
        crate::bep::conformance::trace_model("bep_0003_progress", 3, trace);
        trace = vec![tracker.idle()];
        let extra = peer
            .select(&mut coordinator, dir.path(), if pad { "2" } else { "1" })
            .await?;
        assert_eq!(extra.len(), 1);
        wire = peer.connect(peer.listener.accept().await?.0).await?;
        request(&mut wire, vec![(1, 4)]).await?;
        trace.push(
            json!({"action":"open","args":[pad,true,false],"state":tracker.observe(false).await?}),
        );
    }
    wire.send(PeerMessage::Piece {
        index: 1,
        begin: 0,
        data: b"test".to_vec(),
    })
    .await?;
    for (_, active) in coordinator.active_downloads.drain() {
        assert!(!active.task.await?);
    }
    trace.push(json!({"action":"finish","args":[],"state":tracker.observe(true).await?}));
    crate::bep::conformance::trace_model("bep_0003_progress", 3, trace);
    // Open the real resumed swarm before its output job has been admitted.
    // All bytes exist initially. Then overwrite A without changing its
    // length or inode and verify that a new session detects the damage.
    for changed in [false, true] {
        let path = dir.path().join("0-a");
        if changed {
            std::fs::write(&path, vec![0; first.len()])?;
        }
        let mut trace = vec![tracker.idle()];
        let source = Resumption::default().source(&db, hash, 0).await?;
        let queued = MultiSourceDownload::joined(
            ids[0],
            path,
            first.len() as i64,
            db.clone(),
            CancellationToken::new(),
            vec![source],
            &mut coordinator.swarms,
        );
        trace.push(
            json!({"action":"reopen","args":[pad,changed],"state":tracker.observe(false).await?}),
        );
        // This session has no direct peers. Its outbound connection
        // confirms that the first announce installed its interval.
        let _connection = peer.listener.accept().await?;
        trace.push(json!({"action":"refresh","args":[],"state":tracker.regular().await?}));
        drop(queued);
        trace.push(json!({"action":"stop","args":[],"state":tracker.observe(true).await?}));
        crate::bep::conformance::trace_model("bep_0003_progress", 3, trace);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_progress() -> Result<()> {
    for (pad, private, corrupt, resume) in [
        (false, false, true, false),
        (false, true, false, true),
        (true, false, false, true),
        (true, true, true, false),
    ] {
        timeout(
            Duration::from_secs(30),
            exercise(pad, private, corrupt, resume),
        )
        .await??;
    }
    Ok(())
}
