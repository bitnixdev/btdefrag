use super::*;
use crate::{
    bep::{bep_0009::Magnet, bep_0052::metainfo::TorrentVersion, conformance},
    db::own::OwnDb,
};
use axum::{Router, routing::get};
use futures::TryStreamExt;
use serde_json::json;
use sha1::{Digest, Sha1};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use tokio::{net::TcpListener, task::JoinHandle};

fn channel(contents: &str) -> Result<Feed> {
    let text = format!(
        r#"<rss version="2.0" xmlns:m="http://search.yahoo.com/mrss/" xmlns:t="http://xmlns.ezrss.it/0.1/"><channel>{contents}</channel></rss>"#
    );
    Feed::try_from(text.as_bytes())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0036() -> Result<()> {
    let empty = channel("")?;
    let mut run = vec![
        json!({"state":{"selected":empty.entries.len(),"named":empty.entries.iter().any(|e| !e.title.is_empty())}}),
    ];
    let enclosures = [
        String::new(),
        r#"<enclosure type="text/html" url="https://x.example/8"/>"#.into(),
        r#"<enclosure type="application/x-bittorrent" url="https://x.example/6"/>"#.into(),
        format!(
            r#"<enclosure type="application/x-bittorrent" url="magnet:?xt=urn:btih:{}"/>"#,
            "07".repeat(20)
        ),
    ];
    let legacy = [
        String::new(),
        "<link>https://x.example/1</link>".into(),
        r#"<m:content url="https://x.example/2"/>"#.into(),
        format!(
            "<t:magneturi>magnet:?xt=urn:btih:{}</t:magneturi>",
            "03".repeat(20)
        ),
        format!(r#"<m:hash algo="sha1">{}</m:hash>"#, "04".repeat(20)),
        "<guid>https://x.example/5</guid>".into(),
    ];
    for (primary, enclosure) in enclosures.iter().enumerate() {
        for (alternate, fallback) in legacy.iter().enumerate() {
            for title in ["", "<title>Item</title>"] {
                for delay in ["", "<ttl>17</ttl>"] {
                    for (first, last) in [(enclosure, fallback), (fallback, enclosure)] {
                        let feed = channel(&format!("{delay}<item>{title}{first}{last}</item>"))?;
                        assert!(feed.entries.len() <= 1);
                        let item = feed.entries.first();
                        let selected = match item.map(|i| &i.link.0) {
                            None => 0,
                            Some(url) if url.scheme() == "magnet" => {
                                Magnet::try_from(url.as_str())?.wire_hash()[0]
                            }
                            Some(url) => url.path().trim_start_matches('/').parse()?,
                        };
                        let named = item.is_some_and(|i| i.title == "Item");
                        run.push(json!({"action":"read","args":[primary,alternate,!title.is_empty(),!delay.is_empty()],
                            "state":{"selected":selected,"named":named,"ttl":feed.seconds}}));
                    }
                }
            }
        }
    }
    conformance::trace(36, run);
    Ok(())
}

#[test]
fn metadata_in_the_spec_examples_has_two_distinct_sizes() -> Result<()> {
    let feed = channel(
        r#"<ttl>75</ttl><item>
        <title>WillisEarlBeal-BitTorrent</title>
        <description>One &amp; two</description>
        <m:content url="http://featuredcontent.utorrent.com/torrents/WillisEarlBeal-BitTorrent.torrent" fileSize="12216320"/>
        <enclosure type="application/x-bittorrent" length="12216" url="http://featuredcontent.utorrent.com/torrents/WillisEarlBeal-BitTorrent.torrent"/>
        </item>"#,
    )?;
    let entry = &feed.entries[0];
    assert_eq!(feed.seconds, 75);
    assert_eq!(entry.title, "WillisEarlBeal-BitTorrent");
    assert_eq!(entry.description, "One & two");
    assert_eq!(entry.torrent_bytes, Some(12216));
    assert_eq!(entry.content_bytes, Some(12216320));
    assert_eq!(
        entry.link.0.path(),
        "/torrents/WillisEarlBeal-BitTorrent.torrent"
    );
    Ok(())
}

#[test]
fn legacy_qualified_hashes_and_atom_enclosures() -> Result<()> {
    let topic = "8c056e06fbc16d2a2be79cefbf3e4ddc15396abe";
    let entries = channel(&format!(
        r#"<item>
      <torrent><infohash>{topic}</infohash>
      <contentlength>600162597</contentlength><filename>Title</filename>
      <trackers><group><tracker>udp://tracker.example:9900</tracker></group></trackers>
      </torrent></item>
      <item><t:torrent infohash="{topic}" contentlength="234"/></item>
      <item><guid>{topic}</guid></item>"#
    ))?
    .entries;
    assert_eq!(entries.len(), 3);
    for entry in &entries {
        assert_eq!(
            hex::encode(Magnet::try_from(entry.link.0.as_str())?.wire_hash()),
            topic
        );
    }
    assert_eq!(entries[0].content_bytes, Some(600162597));
    assert_eq!(entries[0].title, "Title");
    assert_eq!(entries[1].content_bytes, Some(234));
    assert_eq!(
        Magnet::try_from(entries[0].link.0.as_str())?
            .trackers()
            .next(),
        Some("udp://tracker.example:9900")
    );
    let extended = channel(&format!(
        r#"<item><torrent>
        <magneturi>magnet:?xt=urn:btih:{topic}&amp;dn=WillisEarlBeal</magneturi>
        <trackers><group order="ordered"><tracker seeds="359" peers="3961">udp://tracker.example:80/announce</tracker></group></trackers>
        </torrent></item>"#
    ))?;
    let magnet = Magnet::try_from(extended.entries[0].link.0.as_str())?;
    assert_eq!(
        magnet.trackers().next(),
        Some("udp://tracker.example:80/announce")
    );
    let atom = Feed::try_from(br#"<feed xmlns="http://www.w3.org/2005/Atom"><entry>
      <title>Atom</title><summary>New</summary><link rel="alternate" href="https://x.example/home"/>
      <link rel="enclosure" type="application/x-bittorrent" length="84" href="https://x.example/file"/>
      </entry></feed>"#.as_slice())?;
    assert_eq!(atom.entries[0].link.0.path(), "/file");
    assert_eq!(atom.entries[0].torrent_bytes, Some(84));
    assert_eq!(atom.entries[0].description, "New");
    Ok(())
}

#[test]
fn malformed_ambiguous_and_non_torrent_inputs() -> Result<()> {
    for xml in [
        "<rss><channel/><channel/></rss>",
        "<rss><channel>",
        r#"<!DOCTYPE rss [<!ENTITY x "boom">]><rss><channel>&x;</channel></rss>"#,
        r#"<feed xmlns="https://unrelated.example"/>"#,
    ] {
        assert!(Feed::try_from(xml.as_bytes()).is_err());
    }
    assert!(Feed::try_from(vec![b'x'; XML_LIMIT + 1].as_slice()).is_err());
    assert!(channel(&"<item><link>https://a.example/t</link></item>".repeat(513)).is_err());
    let feed = channel(&format!(
        r#"<ttl>0</ttl>
        <item><enclosure url="https://x.example/x"/></item>
        <item><enclosure type="application/x-bittorrent"/></item>
        <item><enclosure type="application/x-bittorrent" url="file:///tmp/test"/></item>
        <item><link>https://user:pass@x.example/</link></item>
        <item><m:content xmlns:m="https://unrelated.example" url="https://x.example/"/></item>
        <item><link>magnet:?xt=urn:btih:{}&amp;so=4-2</link></item>
        <item><enclosure type="application/x-bittorrent" url="magnet:?invalid"/><link>https://x.example/valid</link></item>"#,
        "03".repeat(20)
    ))?;
    assert_eq!(feed.seconds, 1800);
    assert_eq!(feed.entries.len(), 1);
    assert_eq!(feed.entries[0].link.0.path(), "/valid");
    Ok(())
}

fn metainfo(private: bool) -> Vec<u8> {
    let mut bytes = b"d4:infod6:lengthi1e4:name1:x12:piece lengthi1e6:pieces20:".to_vec();
    bytes.extend(Sha1::digest(b"x"));
    if private {
        bytes.extend(b"7:privatei1e");
    }
    bytes.extend(b"ee");
    bytes
}

impl Subscription {
    pub(crate) fn loopback(self) -> Self {
        Self {
            client: self.client.loopback(),
            ..self
        }
    }
}

struct Publisher {
    base: String,
    feeds: Arc<AtomicUsize>,
    torrents: Arc<AtomicUsize>,
    valid: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl Publisher {
    async fn listen() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let link = base.clone();
        let feeds = Arc::new(AtomicUsize::new(0));
        let torrents = Arc::new(AtomicUsize::new(0));
        let valid = Arc::new(AtomicBool::new(false));
        let checks = feeds.clone();
        let attempts = torrents.clone();
        let good = valid.clone();
        let app=Router::new()
            .route("/rss",get(move || {
                let rev=checks.fetch_add(1,SeqCst);
                let item=format!(r#"<item><guid>stable</guid><title>../../unsafe</title><enclosure type="application/x-bittorrent" url="{link}/item?rev={rev}"/></item>"#);
                async move {format!("<rss><channel><ttl>2</ttl>{item}{item}</channel></rss>")}
            }))
            .route("/item",get(move || {
                attempts.fetch_add(1,SeqCst);
                let ok=good.load(SeqCst);
                async move {if ok {metainfo(false)} else {b"bad".to_vec()}}
            }))
            .route("/redirect",get(||async{axum::response::Redirect::temporary("/item")}));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Ok(Self {
            base,
            feeds,
            torrents,
            valid,
            task,
        })
    }
    fn reader(
        &self,
        output: Option<&std::path::Path>,
        downloads: Option<Arc<Mutex<Downloads>>>,
        only: Option<String>,
    ) -> Result<Subscription> {
        let request = ReadRssRequest {
            url: format!("{}/rss", self.base),
            output_directory: output.map(|d| d.to_str().unwrap().to_owned()),
            watch: output.is_some(),
            only,
        };
        let sub = Subscription::from_request(request, &TrackerClient::new(), downloads)?;
        Ok(sub.loopback())
    }
}
impl Drop for Publisher {
    fn drop(&mut self) {
        self.task.abort()
    }
}

fn coordinator(db: OwnDb) -> Downloads {
    Downloads::new(
        db,
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0036_poll() -> Result<()> {
    let origin = Publisher::listen().await?;
    let db = OwnDb::connect_in_memory().await?;
    let downloads = Arc::new(Mutex::new(coordinator(db.clone())));
    let dir = tempfile::tempdir()?;
    let mut sub = origin.reader(Some(dir.path()), Some(downloads.clone()), None)?;
    let hash = Metainfo::parse(&metainfo(false))?.info_hash;
    let mut run = vec![json!({"state":{
        "done":db.selected_files(&hash).await?.contains(&0),
        "checked":origin.feeds.load(SeqCst)>0,"attempted":origin.torrents.load(SeqCst)>0}})];
    let mut now = Instant::now();
    let mut ids = Vec::new();
    for (elapsed, valid) in [
        (0, false),
        (1, true),
        (0, false),
        (1, true),
        (1, false),
        (1, true),
        (3, true),
    ] {
        let checked = origin.feeds.load(SeqCst);
        let attempted = origin.torrents.load(SeqCst);
        let prior = ids.len();
        origin.valid.store(valid, SeqCst);
        now += Duration::from_secs(elapsed);
        if let Some(feed) = sub.poll(now).await? {
            for entry in feed.entries {
                ids.extend(entry.deliver(&mut sub, feed.seconds).await.download_ids);
            }
        }
        let wait = sub
            .deadline
            .unwrap()
            .saturating_duration_since(now)
            .as_secs();
        run.push(json!({"action":"poll","args":[elapsed,valid],"state":{
            "wait":wait,"checked":origin.feeds.load(SeqCst)>checked,
            "attempted":origin.torrents.load(SeqCst)>attempted,
            "done":db.selected_files(&hash).await?.contains(&0),
            "started":ids.len()>prior}}));
    }
    conformance::trace_model("bep_0036_poll", 36, run);
    assert_eq!(origin.torrents.load(SeqCst), 2);
    assert_eq!(ids.len(), 1);
    assert!(dir.path().join(hex::encode(hash)).is_dir());
    downloads.lock().await.cancel_download(ids[0]).await?;
    Ok(())
}

#[tokio::test]
async fn preview_never_follows_items_and_http_rejects_unsafe_origins() -> Result<()> {
    let origin = Publisher::listen().await?;
    let preview = origin
        .reader(None, None, None)?
        .updates()
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(preview.len(), 1);
    assert!(preview[0].download_ids.is_empty() && !preview[0].failed);
    let id = &preview[0].id;
    let again = origin
        .reader(None, None, Some(id.clone()))?
        .updates()
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(again[0].id, *id);
    let other = origin
        .reader(None, None, Some("00".repeat(32)))?
        .updates()
        .try_collect::<Vec<_>>()
        .await?;
    assert!(other.is_empty());
    assert!(origin.reader(None, None, Some("bad".to_string())).is_err());
    assert_eq!(origin.feeds.load(SeqCst), 3);
    assert_eq!(origin.torrents.load(SeqCst), 0);
    let client = FeedClient::for_tracker(&TrackerClient::new())?;
    for url in [
        &origin.base,
        "http://localhost/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://192.168.4.1/",
        "http://service.local/",
        "http://a.localhost./",
        "http://alice:pwd@example.com/",
        "ftp://a.example/file",
    ] {
        assert!(client.get(&Url::parse(url)?).await.is_err());
    }
    assert!(client.permits_tracker("udp://tracker.example:1234/announce"));
    assert!(!client.permits_tracker("http://127.0.0.1/announce"));
    assert!(!client.permits_tracker("udp://[::1]:8765"));
    assert!(!client.permits_tracker("https://u:pw@example.org/announce"));
    let client = client.loopback();
    assert!(
        client
            .get(&Url::parse(&format!("{}/redirect", origin.base))?)
            .await
            .is_err()
    );
    assert_eq!(origin.torrents.load(SeqCst), 0);
    assert!(
        client
            .read(&Url::parse(&format!("{}/rss", origin.base))?, 15)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn public_only_and_no_symlinked_subdirectory() -> Result<()> {
    let private = Metainfo::parse(&metainfo(true))?;
    assert!(MagnetDownload::from_metainfo(private).public().is_err());
    #[cfg(unix)]
    {
        let public = Metainfo::parse(&metainfo(false))?;
        let temp = tempfile::tempdir()?;
        let target = tempfile::tempdir()?;
        let db = OwnDb::connect_in_memory().await?;
        let mut coordinator = coordinator(db.clone());
        let hash = public.info_hash;
        std::os::unix::fs::symlink(target.path(), temp.path().join(hex::encode(hash)))?;
        assert!(
            MagnetDownload::from_metainfo(public)
                .public()?
                .start_in(&mut coordinator, temp.path())
                .await
                .is_err()
        );
        assert!(db.selected_files(&hash).await?.is_empty());
        assert_eq!(std::fs::read_dir(target.path())?.count(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn a_magnet_item_preserves_file_selection_and_skips_private_cached_topics() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let folder = tempfile::tempdir()?;
    let destination = Destination {
        folder: folder.path().to_owned(),
        downloads: Arc::new(Mutex::new(coordinator(db.clone()))),
    };
    let client = FeedClient::for_tracker(&TrackerClient::new())?;
    for private in [false, true] {
        let mut info=b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beee4:name3:set12:piece lengthi4e6:pieces20:".to_vec();
        info.extend(Sha1::digest(b"ab"));
        if private {
            info.extend(b"7:privatei1e");
        }
        info.push(b'e');
        let hash: [u8; 20] = Sha1::digest(&info).into();
        db.upsert_torrent(
            &hash,
            "set",
            4,
            2,
            &[],
            &[1; 20],
            6881,
            Some(&info),
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        let item = format!(
            r#"<item><enclosure type="application/x-bittorrent" url="magnet:?xt=urn:btih:{}&amp;so=1&amp;x.pe=127.0.0.1:14241"/></item>"#,
            hex::encode(hash)
        );
        let link = channel(&item)?.entries.pop().unwrap().link;
        let result = destination.schedule(&client, link).await;
        let selected = db.selected_files(&hash).await?;
        if private {
            assert!(result.is_err() && selected.is_empty());
            assert!(!folder.path().join(hex::encode(hash)).exists());
        } else {
            let ids = result?;
            assert_eq!(ids.len(), 1);
            assert_eq!(selected, HashSet::from([1]));
            destination
                .downloads
                .lock()
                .await
                .cancel_download(ids[0])
                .await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn anonymous_feed_and_enclosure_require_socks_name_resolution() -> Result<()> {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let tracker = Arc::new(TrackerClient::anonymous(
        listener.local_addr()?.to_string().parse().unwrap(),
    )?);
    let db = OwnDb::connect_in_memory().await?;
    let downloads = Arc::new(Mutex::new(Downloads::new(
        db.clone(),
        tracker.clone(),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    )));
    let output = tempfile::tempdir()?;
    let request = ReadRssRequest {
        url: "http://news.invalid/feed".into(),
        output_directory: Some(output.path().to_str().unwrap().into()),
        watch: false,
        only: None,
    };
    let reader = Subscription::from_request(request, &tracker, Some(downloads.clone()))?;
    let proxy = async {
        let rss=br#"<rss><channel><item><enclosure type="application/x-bittorrent" url="http://files.invalid/file"/></item></channel></rss>"#.to_vec();
        for (name, path, body) in [
            ("news.invalid", "/feed", rss),
            ("files.invalid", "/file", metainfo(false)),
        ] {
            let (mut socket, _) = listener.accept().await?;
            let mut greeting = [0; 3];
            socket.read_exact(&mut greeting).await?;
            assert_eq!(greeting, [5, 1, 0]);
            socket.write_all(&[5, 0]).await?;
            let mut connect = [0; 4];
            socket.read_exact(&mut connect).await?;
            assert_eq!(connect, [5, 1, 0, 3]);
            let mut host = vec![0; usize::from(socket.read_u8().await?)];
            socket.read_exact(&mut host).await?;
            assert_eq!(host, name.as_bytes());
            assert_eq!(socket.read_u16().await?, 80);
            socket.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0]).await?;
            let mut lines = BufReader::new(&mut socket).lines();
            assert_eq!(
                lines.next_line().await?.unwrap(),
                format!("GET {path} HTTP/1.1")
            );
            while let Some(header) = lines.next_line().await? {
                if header.is_empty() {
                    break;
                }
                let field = header.split(':').next().unwrap().to_ascii_lowercase();
                assert!(!matches!(
                    field.as_str(),
                    "user-agent" | "referer" | "forwarded" | "x-forwarded-for"
                ));
            }
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await?;
            socket.write_all(&body).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let consume = async { Ok::<_, anyhow::Error>(reader.updates().try_collect::<Vec<_>>().await?) };
    let (_, entries) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(proxy, consume)
    })
    .await??;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].download_ids.len(), 1);
    let hash = Metainfo::parse(&metainfo(false))?.info_hash;
    assert!(db.selected_files(&hash).await?.contains(&0));
    downloads
        .lock()
        .await
        .cancel_download(entries[0].download_ids[0])
        .await?;
    Ok(())
}

mod media;
mod refresh;
mod trackers;
