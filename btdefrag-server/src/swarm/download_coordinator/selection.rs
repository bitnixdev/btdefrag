//! Record real, paused HTTP announces while the same public magnet gains
//! another selection. No endpoint is embedded in the original metadata.
use super::*;
use axum::{Router, http::Uri, routing::get};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio::time::{Duration, timeout};

const SUCCESS: &[u8] = b"d8:intervali300e5:peers0:e";
const NEVER: &[u8] = b"d14:failure reason4:busy8:retry in5:nevere";
const BUSY: &[u8] = b"d14:failure reason4:busye";

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0012_selection() -> Result<()> {
    for (extend, before, private, reply) in [
        (true, false, false, BUSY),
        (true, true, false, NEVER),
        (false, false, false, NEVER),
        (false, true, false, BUSY),
        (true, false, false, SUCCESS),
        (false, true, false, SUCCESS),
        (true, false, true, SUCCESS),
    ] {
        let db = OwnDb::connect_in_memory().await?;
        let data = b"abc";
        let mut info = b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beed6:lengthi1e4:pathl1:ceee4:name3:set12:piece lengthi4e6:pieces20:".to_vec();
        info.extend(Sha1::digest(data));
        if private {
            info.extend(b"7:privatei1e");
        }
        info.push(b'e');
        let hash: [u8; 20] = Sha1::digest(&info).into();
        db.upsert_torrent(
            &hash,
            "set",
            4,
            3,
            &[],
            &[1; 20],
            6881,
            Some(&info),
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let dir = tempfile::tempdir()?;
        let mut coordinator = DownloadCoordinator::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [1; 20],
            6881,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let host = listener.local_addr()?;
        let release = Arc::new(Notify::new());
        let hold = release.clone();
        let (tx, mut requests) = mpsc::unbounded_channel();
        let app = Router::new().fallback(get(move |uri: Uri| {
            let number = u8::from(uri.path() == "/backup");
            let hold = hold.clone();
            let _ = tx.send(number);
            async move {
                if number == 0 {
                    hold.notified().await;
                    reply
                } else {
                    SUCCESS
                }
            }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let magnet = format!("magnet:?xt=urn:btih:{}", hex::encode(hash));
        let first = format!("&tr=http://{host}/first");
        let backup = format!("{first}&tr=http://{host}/backup");
        let mut trace = vec![json!({"state":{"active":db.selected_files(&hash).await?}})];
        let mut sent = Vec::new();
        let mut steps = vec![
            ("start", json!([private]), "0", ""),
            (
                "supply",
                json!([extend]),
                if extend { "1" } else { "0" },
                first.as_str(),
            ),
            ("append", json!([]), "2", backup.as_str()),
        ];
        if !private {
            steps.insert(
                if before { 2 } else { 3 },
                ("answer", json!([reply == SUCCESS]), "", ""),
            );
        }
        for (step, args, so, urls) in steps {
            if step == "answer" {
                release.notify_one();
            } else {
                let text = format!("{magnet}&so={so}{urls}");
                coordinator
                    .resolver()
                    .select(&text)
                    .await?
                    .start(&mut coordinator, dir.path())
                    .await?;
            }
            let expect = !private
                && (step == "supply"
                    || (reply != SUCCESS && step == if before { "append" } else { "answer" }));
            let limit = if expect {
                Duration::from_secs(2)
            } else {
                Duration::from_millis(75)
            };
            if let Ok(Some(id)) = timeout(limit, requests.recv()).await {
                sent.push(id);
                sent.extend(std::iter::from_fn(|| requests.try_recv().ok()));
            }
            trace.push(json!({"action":step,"args":args,"state":{"active":db.selected_files(&hash).await?,"sent":sent}}));
        }
        server.abort();
        crate::bep::conformance::trace_model("bep_0012_selection", 12, trace);
    }
    Ok(())
}
