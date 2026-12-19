use super::*;
use crate::bep::bep_0053::FileSelection;

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0036_trackers() -> Result<()> {
    let client = FeedClient::for_tracker(&TrackerClient::new())?;
    let empty = channel("")?;
    let mut run = vec![json!({"state":{"topic":empty.entries.len()}})];
    let sources = [
        "",
        "https://extra.example/announce?one=1&amp;two=2",
        "http://127.0.0.1/blocked",
        "udp://extra.example:80/announce",
    ];
    for kind in 0..=4 {
        for embedded in [false, true] {
            let tracker = if embedded {
                "&amp;tr=https://native.example/announce"
            } else {
                ""
            };
            let legacy = format!(
                "<link>magnet:?xt=urn:btih:{}&amp;so=0{tracker}</link>",
                "02".repeat(20)
            );
            let topic = "01".repeat(20);
            let primary = match kind {
                0 => String::new(),
                2 => r#"<enclosure type="application/x-bittorrent" length="21"
                                    url="https://files.example/item"/>"#
                    .to_owned(),
                _ => {
                    let mime = if kind == 3 {
                        "application/xml"
                    } else {
                        "application/x-bittorrent"
                    };
                    let selection = if kind == 4 { "" } else { "1" };
                    let url = format!("magnet:?xt=urn:btih:{topic}&amp;so={selection}{tracker}");
                    format!(r#"<enclosure type="{mime}" length="21" url="{url}"/>"#)
                }
            };
            for (extra, address) in sources.iter().enumerate() {
                let supplement = format!(
                    r#"<torrent><trackers><group order="ordered"><tracker>{address}</tracker></group></trackers></torrent>"#
                );
                for body in [
                    format!("{legacy}{supplement}{primary}"),
                    format!("{primary}{legacy}{supplement}"),
                ] {
                    let parsed = channel(&format!("<item>{body}</item>"))?;
                    let mut selected = Vec::new();
                    let mut trackers = Vec::new();
                    let mut length = 0;
                    let mut topic = 0;
                    if let Some(entry) = parsed.entries.first() {
                        length = entry.torrent_bytes.unwrap_or_default();
                        if entry.link.0.scheme() == "magnet" {
                            let magnet = Magnet::try_from(entry.link.0.as_str())?
                                .in_feed(|address| client.permits_tracker(address));
                            topic = magnet.wire_hash()[0];
                            selected.extend(
                                FileSelection::try_from(&magnet)?.pending(2, &HashSet::new())?,
                            );
                            for address in magnet.trackers() {
                                trackers.push(match address {
                                    "https://native.example/announce" => 1,
                                    "https://extra.example/announce?one=1&two=2" => 2,
                                    "udp://extra.example:80/announce" => 3,
                                    _ => 4,
                                });
                            }
                        } else if entry.link.0.as_str() == "https://files.example/item" {
                            topic = 3;
                        }
                    }
                    run.push(
                        json!({"action":"read","args":[kind,embedded,extra],"state":{
                            "topic":topic,"length":length,"selected":selected,"trackers":trackers
                        }}),
                    );
                }
            }
        }
    }
    conformance::trace_model("bep_0036_trackers", 36, run);
    Ok(())
}

#[tokio::test]
async fn enclosure_with_only_supplemental_tracker_announces_selected_file() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let meta = Metainfo::parse(&metainfo(false))?;
    db.upsert_torrent(
        &meta.info_hash,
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
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host = listener.local_addr()?;
    let feed = format!(
        r#"<rss><channel><item>
        <enclosure type="application/x-bittorrent" length="21" url="magnet:?xt=urn:btih:{}&amp;so=0"/>
        <torrent><trackers><group order="ordered"><tracker>http://{host}/announce</tracker></group></trackers></torrent>
        </item></channel></rss>"#,
        hex::encode(meta.info_hash)
    );
    let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new()
        .route("/rss", get(move || async move { feed }))
        .route(
            "/announce",
            get(move |uri: axum::http::Uri| {
                let _ = tx.send(uri);
                async { b"d8:intervali300e5:peers0:e".as_slice() }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let output = tempfile::tempdir()?;
    let queue = Arc::new(Mutex::new(coordinator(db.clone())));
    let request = ReadRssRequest {
        url: format!("http://{host}/rss"),
        output_directory: Some(output.path().to_string_lossy().into_owned()),
        ..Default::default()
    };
    let entries = Subscription::from_request(request, &TrackerClient::new(), Some(queue.clone()))?
        .loopback()
        .updates()
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].torrent_bytes, Some(21));
    assert_eq!(entries[0].download_ids.len(), 1);
    assert_eq!(
        db.selected_files(&meta.info_hash).await?,
        HashSet::from([0])
    );
    let announced = tokio::time::timeout(Duration::from_secs(3), requests.recv()).await;
    queue
        .lock()
        .await
        .cancel_download(entries[0].download_ids[0])
        .await?;
    server.abort();
    let uri = announced?.context("missing tracker request")?;
    assert!(uri.query().is_some_and(|q| q.contains("info_hash=")));
    Ok(())
}
