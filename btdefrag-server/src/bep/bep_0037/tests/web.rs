//! Run an RSS selection all the way to an authenticated file. A SOCKS5
//! stand-in owns every .invalid name. The trap must see no direct request.
use super::*;
use crate::bep::{
    bep_0003::{http::url_encode_bytes, piece_map::PieceMap},
    bep_0019::WebAccess,
    bep_0036::{FeedClient, Subscription},
};
use crate::torrent::Metainfo;
use btdefrag_proto::btdefrag::ReadRssRequest;
use futures::TryStreamExt;
use tokio::sync::Mutex;
use url::Url;

const HOSTS: [&str; 5] = [
    "news.invalid",
    "meta.invalid",
    "mirror.invalid",
    "script.invalid",
    "reserve.invalid",
];
const RSS:&[u8]=br#"<rss><channel><item><enclosure type="application/x-bittorrent" url="http://meta.invalid/item"/></item></channel></rss>"#;

struct Publisher {
    gateway: TcpListener,
    trap: TcpListener,
}

impl Publisher {
    async fn local() -> Result<Self> {
        Ok(Self {
            gateway: TcpListener::bind("127.0.0.1:0").await?,
            trap: TcpListener::bind("127.0.0.1:0").await?,
        })
    }

    fn metainfo(&self, mirror: Option<&str>, scripts: &[&str]) -> Result<Vec<u8>> {
        use serde_bencode::value::Value::{Bytes, Int, List};
        let info = Dict(
            [
                (b"length".to_vec(), Int(1)),
                (b"name".to_vec(), Bytes(b"x".to_vec())),
                (b"piece length".to_vec(), Int(1)),
                (b"pieces".to_vec(), Bytes(Sha1::digest(b"x").to_vec())),
            ]
            .into(),
        );
        let mut root = std::collections::HashMap::from([(b"info".to_vec(), info)]);
        if let Some(file) = mirror {
            root.insert(b"url-list".to_vec(), Bytes(file.as_bytes().to_vec()));
        }
        root.insert(
            b"httpseeds".to_vec(),
            List(
                scripts
                    .iter()
                    .map(|url| Bytes(url.as_bytes().to_vec()))
                    .collect(),
            ),
        );
        Ok(serde_bencode::to_bytes(&Dict(root))?)
    }

    fn route(&self) -> Result<AnonymousProxy> {
        Ok(AnonymousProxy(self.gateway.local_addr()?))
    }

    async fn respond(&self, socket: &mut TcpStream, reply: u8, body: &[u8]) -> Result<()> {
        let status = if reply == 1 {
            format!(
                "307 Temporary Redirect\r\nLocation: http://{}/forbidden",
                self.trap.local_addr()?
            )
        } else {
            "200 OK".into()
        };
        socket
            .write_all(
                format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        socket.write_all(body).await?;
        Ok(())
    }

    async fn tunnel(&self, reply: u8, meta: &[u8]) -> Result<Value> {
        let (mut socket, _) = self.gateway.accept().await?;
        let mut greeting = [0; 3];
        socket.read_exact(&mut greeting).await?;
        ensure!(greeting == [5, 1, 0]);
        socket.write_all(&[5, 0]).await?;
        let mut header = [0; 4];
        socket.read_exact(&mut header).await?;
        ensure!(header == [5, 1, 0, 3], "SOCKS name expected");
        let mut bytes = vec![0; socket.read_u8().await? as usize];
        socket.read_exact(&mut bytes).await?;
        let host = std::str::from_utf8(&bytes)?;
        let source = HOSTS
            .iter()
            .position(|candidate| *candidate == host)
            .context("unexpected destination")?
            + 1;
        ensure!(socket.read_u16().await? == 80);
        socket
            .write_all(&[5, if reply == 0 { 5 } else { 0 }, 0, 1, 127, 0, 0, 1, 0, 0])
            .await?;

        let mut lines = BufReader::new(&mut socket).lines();
        let request = lines.next_line().await?;
        let mut leak = false;
        let mut script = false;
        if let Some(ref line) = request {
            let path = line
                .strip_prefix("GET ")
                .and_then(|raw| raw.strip_suffix(" HTTP/1.1"))
                .context("missing GET")?;
            let url = Url::parse(&format!("http://{host}{path}"))?;
            ensure!(url.path() == ["/rss", "/item", "/x", "/seed", "/seed"][source - 1]);
            script = url.query_pairs().any(|(k, _)| k == "info_hash")
                && url.query_pairs().any(|(k, v)| k == "piece" && v == "0");
            leak |= url
                .query_pairs()
                .any(|(key, _)| !matches!(key.as_ref(), "info_hash" | "piece") || source < 4);
            while let Some(field) = lines.next_line().await? {
                if field.is_empty() {
                    break;
                }
                let name = field.split(':').next().unwrap().to_ascii_lowercase();
                leak |= matches!(
                    name.as_str(),
                    "user-agent"
                        | "referer"
                        | "forwarded"
                        | "x-forwarded-for"
                        | "x-real-ip"
                        | "via"
                        | "cookie"
                        | "authorization"
                );
            }
            let body = match source {
                1 => RSS,
                2 => meta,
                _ => b"x",
            };
            self.respond(&mut socket, reply, body).await?;
        }
        Ok(
            json!({"action":"tunnel","args":[reply],"state":{"source":source,"requested":request.is_some(),"script":script,"leak":leak}}),
        )
    }

    async fn delivery(self, plan: &[u8]) -> Result<Vec<Value>> {
        let proxy = self.route()?;
        let tracker = Arc::new(TrackerClient::anonymous(proxy)?);
        let downloads = Arc::new(Mutex::new(
            Downloads::new(
                OwnDb::connect_in_memory().await?,
                tracker.clone(),
                SwarmRoutes::anonymous(proxy),
                LOCAL,
                std::num::NonZeroU16::new(0),
            )
            .with_webseeds(true),
        ));
        let directory = tempfile::tempdir()?;
        let meta = self.metainfo(
            Some("http://mirror.invalid/x"),
            &["http://script.invalid/seed", "http://reserve.invalid/seed"],
        )?;
        let file = directory
            .path()
            .join(hex::encode(Metainfo::parse(&meta)?.info_hash))
            .join("0-x");
        let subscription = Subscription::from_request(
            ReadRssRequest {
                url: "http://news.invalid/rss".to_owned(),
                output_directory: Some(directory.path().to_string_lossy().into_owned()),
                watch: false,
                only: None,
            },
            &tracker,
            Some(downloads.clone()),
        )?;
        let mut log = vec![
            json!({"state":{"saved":file.exists(),"leak":self.trap.accept().now_or_never().is_some()}}),
        ];
        let serve = async {
            for &reply in plan {
                log.push(self.tunnel(reply, &meta).await?);
            }
            Ok::<_, anyhow::Error>(())
        };
        let download = async {
            if let Ok(entries) = subscription.updates().try_collect::<Vec<_>>().await {
                ensure!(entries.len() == 1);
                if !entries[0].failed {
                    ensure!(entries[0].download_ids.len() == 1);
                    while tokio::fs::read(&file).await.ok().as_deref() != Some(b"x") {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(serve, download)?;
        let saved = tokio::fs::read(&file).await.ok().as_deref() == Some(b"x");
        let leak = self.gateway.accept().now_or_never().is_some()
            || self.trap.accept().now_or_never().is_some();
        log.push(json!({"action":"close","args":[],"state":{"saved":saved,"leak":leak}}));
        Ok(log)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0037_web() -> Result<()> {
    for plan in [
        &[0][..],
        &[1],
        &[2, 0],
        &[2, 1],
        &[2, 2, 2],
        &[2, 2, 0, 2],
        &[2, 2, 1, 2],
        &[2, 2, 0, 0, 2],
        &[2, 2, 0, 1, 2],
        &[2, 2, 1, 0, 2],
        &[2, 2, 1, 1, 2],
    ] {
        let log = timeout(WAIT, Publisher::local().await?.delivery(plan))
            .await
            .with_context(|| format!("incomplete proxy flow {plan:?}"))??;
        crate::bep::conformance::trace_model("bep_0037_web", 37, log);
    }
    Ok(())
}

// The main trace uses public-shaped names. Exercise literal destinations
// separately so a direct retry actually reaches an observable local socket.
#[tokio::test]
async fn bep_0037_web_refused_connect_never_retries_directly() -> Result<()> {
    for script in [false, true] {
        let publisher = Publisher::local().await?;
        let origin = publisher.trap.local_addr()?;
        let proxy = Arc::new(TrackerClient::anonymous(publisher.route()?)?);
        let access = WebAccess::loopback(proxy.clone());
        let feed = FeedClient::for_tracker(&proxy)?.loopback();
        let url = format!("http://{origin}/first");
        let backup = format!("http://{origin}/backup");
        let mut scripts = vec![backup.as_str()];
        if script {
            scripts.insert(0, url.as_str());
        }
        let meta =
            Metainfo::parse(&publisher.metainfo((!script).then_some(url.as_str()), &scripts)?)?;
        let web = meta
            .web_seeds
            .bind(&meta, &[(0, 0)])?
            .context("missing HTTP source")?;

        let consumer = async {
            assert!(
                feed.get(&Url::parse(&url)?).await.is_err(),
                "a refused feed must fail"
            );
            let batch = web
                .download(&access, PieceMap::new(1, 1, 0, 1), 0..1, |idx, bytes| {
                    Ok(idx == 0 && bytes == b"x")
                })
                .await?
                .context("no working endpoint")?;
            assert_eq!(batch.pieces, [(0, b"x".to_vec())]);
            Ok::<_, anyhow::Error>(())
        };
        let terminate = async {
            // Feed and first seed are both refused. Only the backup succeeds.
            for accept in [false, false, true] {
                let mut tunnel = Tunnel::accept(&publisher.gateway, accept).await?;
                ensure!(tunnel.port == origin.port() && !tunnel.hostname);
                let mut lines = BufReader::new(&mut tunnel.socket).lines();
                let line = lines.next_line().await?;
                if !accept {
                    ensure!(line.is_none(), "HTTP body after refused CONNECT");
                    continue;
                }
                assert_eq!(
                    line.context("missing backup")?,
                    format!(
                        "GET /backup?info_hash={}&piece=0 HTTP/1.1",
                        url_encode_bytes(&meta.info_hash)
                    )
                );
                while let Some(field) = lines.next_line().await? {
                    if field.is_empty() {
                        break;
                    }
                }
                publisher.respond(&mut tunnel.socket, 2, b"x").await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            _=publisher.trap.accept()=>bail!("direct retry after SOCKS refusal"),
            result=timeout(WAIT,async{tokio::try_join!(consumer,terminate)})=>{result??;}
        }
    }
    Ok(())
}
