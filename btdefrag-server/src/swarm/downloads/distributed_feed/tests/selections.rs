//! Use the same output directory, signed revision and catalog across clients.
//! Empty regular files reach publication without peer traffic. Their digest
//! is identical, but each original index still has its own location.
use super::*;
use crate::bep::{bep_0036::Subscription, bep_0046::Updates};
use crate::db::own::DownloadState;
use axum::{Router, routing::get};
use btdefrag_proto::btdefrag::{ReadRssRequest, RssEntry};
use futures::TryStreamExt;
use sha1::{Digest, Sha1};
use std::fs;
use tokio::sync::Mutex;

struct Catalog {
    db: OwnDb,
    queue: Arc<Mutex<Downloads>>,
    output: tempfile::TempDir,
    hash: [u8; 20],
}

impl Catalog {
    async fn open() -> Result<Self> {
        let db = OwnDb::connect_in_memory().await?;
        let mut info = b"d5:bep49de5:filesld6:lengthi0e4:pathl1:ae4:sha120:".to_vec();
        info.extend(Sha1::digest([]));
        info.extend(b"ed6:lengthi0e4:pathl4:meta1:beed6:lengthi0e4:pathl1:ce4:sha120:");
        info.extend(Sha1::digest([]));
        info.extend(b"ed4:attr1:p6:lengthi4e4:pathl3:padeed4:attr1:l4:pathl1:de12:symlink pathl1:aeee4:name3:set12:piece lengthi4e6:pieces20:");
        info.extend(Sha1::digest([0u8; 4]));
        info.push(b'e');
        let bytes = [b"d4:info".as_slice(), &info, b"e"].concat();
        let meta = Metainfo::parse(&bytes)?;
        let hash = meta.info_hash;
        db.upsert_torrent(
            &hash,
            &meta.name,
            meta.piece_length,
            meta.total_size(),
            &[],
            &[1; 20],
            6881,
            Some(&info),
            None,
            TorrentVersion::V1Only,
        )
        .await?;
        Ok(Self {
            queue: Arc::new(Mutex::new(downloads(&db))),
            db,
            output: tempfile::tempdir()?,
            hash,
        })
    }

    fn directory(&self) -> String {
        self.output.path().to_str().unwrap().to_owned()
    }

    async fn entries(
        &self,
        queries: &[&str],
        output_directory: Option<String>,
        only: Option<String>,
    ) -> Result<Vec<RssEntry>> {
        let topic = hex::encode(self.hash);
        let mut xml = String::from("<rss><channel>");
        for query in queries {
            let escaped = query.replace('&', "&amp;");
            xml.push_str(&format!(r#"<item><guid>{topic}</guid>
              <link>magnet:?xt=urn:btih:{topic}</link>
              <enclosure type="application/x-bittorrent" url="magnet:?xt=urn:btih:{topic}{escaped}"/></item>"#));
        }
        xml.push_str("</channel></rss>");
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let request = ReadRssRequest {
            url: format!("http://{}/rss", listener.local_addr()?),
            output_directory,
            only,
            ..Default::default()
        };
        let reader =
            Subscription::from_request(request, &TrackerClient::new(), Some(self.queue.clone()))?
                .loopback();
        let app = Router::new().route("/rss", get(move || async move { xml }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let entries = reader.updates().try_collect::<Vec<_>>().await;
        server.abort();
        Ok(entries?)
    }

    async fn rss(&self, queries: &[&str]) -> Result<usize> {
        let entries = self.entries(queries, Some(self.directory()), None).await?;
        ensure!(
            !entries.is_empty() && entries.iter().all(|entry| !entry.failed),
            "invalid RSS selection"
        );
        Ok(entries.iter().map(|entry| entry.download_ids.len()).sum())
    }

    async fn admit(&self, delivery: u8, choice: usize) -> Result<usize> {
        let oversized = format!("&so=0&dn={}&so=", "a".repeat(16_384));
        let cases: &[&[&str]] = &[
            &["&so=0"],
            &["&so=1"],
            &["&so=2"],
            &["&so=3-4"],
            &["&so=0,5"],
            &["&so="],
            &["&so=0-2&so=1"],
            &[""],
            &["&so=1-3&so=2"],
            &["&so=0", "&so=1-2"],
            &[&oversized],
        ];
        let queries = cases[choice];
        if delivery == 0 {
            return self.rss(queries).await;
        }
        let mut added = 0;
        for query in queries {
            let head = Published::head(self.hash, 1)?;
            let uri = format!("{}{query}", head.uri());
            if delivery == 1 {
                let updates = Updates::new(head, self.db.clone(), self.queue.clone());
                let source = UpdateSource::try_from(uri.as_str())?;
                added += updates.once(source, self.output.path()).await?.len();
            } else {
                let request = DistributedFeedRequest {
                    reference: Some(Reference::Magnet(uri)),
                    output_directory: Some(self.directory()),
                    ..Default::default()
                };
                let resolver = self.queue.lock().await.sources();
                let selection = resolver.prepare_feed(request, Some(&head)).await?;
                let mut queue = self.queue.lock().await;
                added += selection.apply(&mut queue).await?.download_ids.len();
            }
        }
        Ok(added)
    }

    async fn observe(&self) -> Result<serde_json::Value> {
        timeout(Duration::from_secs(4), async {
            loop {
                let rows = self.db.get_active_downloads().await?;
                if rows.iter().all(|row| row.state == DownloadState::Complete) {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await??;
        let mut published = HashSet::new();
        let folder = self.output.path().join(hex::encode(self.hash));
        if folder.exists() {
            for entry in fs::read_dir(folder)? {
                let entry = entry?;
                let name = entry.file_name().into_string().unwrap();
                ensure!(entry.file_type()?.is_file() && fs::read(entry.path())?.is_empty());
                let index = name
                    .split_once('-')
                    .context("missing original index")?
                    .0
                    .parse::<i32>()?;
                ensure!(published.insert(index), "duplicate publication");
            }
        }
        Ok(json!({"active":self.db.selected_files(&self.hash).await?,"published":published}))
    }

    async fn replay(steps: impl IntoIterator<Item = (u8, usize)>) -> Result<()> {
        let catalog = Self::open().await?;
        let mut run = vec![json!({"state":catalog.observe().await?})];
        for (delivery, choice) in steps {
            let result = catalog.admit(delivery, choice).await;
            let mut state = catalog.observe().await?;
            state["rejected"] = json!(result.is_err());
            state["added"] = json!(result.unwrap_or(0));
            run.push(json!({"action":"admit","args":[delivery,choice],"state":state}));
        }
        trace_model("bep_0053_feeds", 53, run);
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0053_feeds() -> Result<()> {
    for delivery in [2, 1, 0] {
        Catalog::replay([5, 4, 10, 3, 2, 2, 1, 8, 0, 6, 7].map(|choice| (delivery, choice)))
            .await?;
        Catalog::replay([(delivery, 9), (delivery, 9)]).await?;
    }
    Catalog::replay([(2, 1), (0, 2), (1, 2), (2, 8), (0, 0), (1, 1), (2, 7)]).await
}

#[tokio::test]
async fn bep_0036_preview_id_preserves_scope_when_feed_changes() -> Result<()> {
    let catalog = Catalog::open().await?;
    let preview = catalog
        .entries(&["&so=1", "&so=2", "&so=1"], None, None)
        .await?;
    assert_eq!(preview.len(), 2);
    let id = preview[0].id.clone();
    assert_ne!(id, preview[1].id);
    let changed = catalog
        .entries(
            &["", "&so=0-2", "&so="],
            Some(catalog.directory()),
            Some(id.clone()),
        )
        .await?;
    assert!(changed.is_empty());
    assert!(catalog.db.selected_files(&catalog.hash).await?.is_empty());
    let scoped = catalog
        .entries(
            &["&so=0", "&so=1", "&so=2"],
            Some(catalog.directory()),
            Some(id),
        )
        .await?;
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].download_ids.len(), 1);
    assert_eq!(
        catalog.observe().await?,
        json!({"active":[1],"published":[1]})
    );
    Ok(())
}

#[tokio::test]
async fn bep_0049_existing_output_is_never_replaced_by_an_empty_feed_item() -> Result<()> {
    let catalog = Catalog::open().await?;
    let folder = catalog.output.path().join(hex::encode(catalog.hash));
    fs::create_dir(&folder)?;
    let file = folder.join("0-a");
    fs::write(&file, b"kept")?;
    assert_eq!(catalog.admit(2, 0).await?, 1);
    timeout(Duration::from_secs(4), async {
        loop {
            let rows = catalog.db.get_active_downloads().await?;
            if rows.iter().any(|row| row.state == DownloadState::Failed) {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await??;
    assert_eq!(fs::read(file)?, b"kept");
    assert!(catalog.db.selected_files(&catalog.hash).await?.is_empty());
    Ok(())
}
