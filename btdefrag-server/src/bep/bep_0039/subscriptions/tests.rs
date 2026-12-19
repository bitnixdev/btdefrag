mod publication;

mod hints;
use super::{Publication, Runtime, Subscription, Updates};
use crate::{
    bep::{bep_0035::SigningIdentity, conformance},
    db::own::OwnDb,
    swarm::downloads::Downloads,
    tracker::TrackerClient,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    http::{StatusCode, Uri},
    routing::get,
};
use serde_bencode::value::Value::{self, Bytes, Dict, Int};
use serde_json::json;
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Return explicitly selected responses and record actual HTTP targets.
#[derive(Default)]
struct Visits {
    requests: Vec<Uri>,
    reply: Option<(StatusCode, Vec<u8>)>,
}

struct Publisher {
    base: String,
    visits: Arc<Mutex<Visits>>,
    stop: CancellationToken,
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.stop.cancel()
    }
}

impl Publisher {
    async fn listen() -> Result<Self> {
        let visits = Arc::new(Mutex::new(Visits::default()));
        let accept = visits.clone();
        let app = Router::new().route(
            "/{entry}",
            get(move |uri: Uri| {
                let reply = {
                    let mut log = accept.lock().unwrap();
                    log.requests.push(uri);
                    log.reply.take()
                };
                async move { reply.unwrap_or((StatusCode::BAD_GATEWAY, Vec::new())) }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let stop = CancellationToken::new();
        let done = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(done.cancelled_owned())
                .await
                .unwrap();
        });
        Ok(Self { base, visits, stop })
    }

    fn reply(&self, status: StatusCode, body: Vec<u8>) {
        self.visits.lock().unwrap().reply = Some((status, body));
    }

    fn target(&self, topics: &[String]) -> Result<(i32, i32)> {
        let requests = std::mem::take(&mut self.visits.lock().unwrap().requests);
        if requests.is_empty() {
            return Ok((-1, -1));
        }
        ensure!(
            requests.len() == 1,
            "a single poll checked multiple endpoints"
        );
        let uri = &requests[0];
        let path = uri
            .path()
            .strip_prefix('/')
            .context("missing slash")?
            .parse()?;
        let query = uri.query().context("expected query")?;
        let digest = query
            .strip_prefix("channel=stable%2Fweekly&info_hash=")
            .context("query lost or duplicated")?;
        let topic = topics
            .iter()
            .position(|other| other == digest)
            .context("wrong topic")?;
        Ok((path, topic.try_into()?))
    }

    fn endpoint(&self, id: u8) -> String {
        format!("{}/{id}?channel=stable%2Fweekly", self.base)
    }

    fn edition(&self, id: u8, issuer: Option<&[u8]>, private: bool) -> Result<Vec<u8>> {
        let mut info: HashMap<Vec<u8>, Value> = HashMap::from([
            (
                b"name".to_vec(),
                Bytes(format!("edition-{id}").into_bytes()),
            ),
            (b"piece length".to_vec(), Int(16384)),
            (b"length".to_vec(), Int(1)),
            (b"pieces".to_vec(), Bytes(Sha1::digest([id]).to_vec())),
        ]);
        if id != 3 {
            let route = if id < 2 && issuer.is_some() { 9 } else { id };
            info.insert(
                b"update-url".to_vec(),
                Bytes(self.endpoint(route).into_bytes()),
            );
        }
        if let Some(der) = issuer {
            info.insert(b"originator".to_vec(), Bytes(der.to_vec()));
        }
        if private {
            info.insert(b"private".to_vec(), Int(1));
        }
        Ok(serde_bencode::to_bytes(&Dict(
            [(b"info".to_vec(), Dict(info))].into(),
        ))?)
    }

    fn signed(&self, id: u8, signer: &SigningIdentity) -> Result<Vec<u8>> {
        let torrent = self.edition(id, Some(&signer.certificate_der()?), false)?;
        let extra = serde_bencode::to_bytes(&Dict(
            [(
                b"update-url".to_vec(),
                Bytes(self.endpoint(id).into_bytes()),
            )]
            .into(),
        ))?;
        signer.sign(&torrent, (id < 2).then_some(extra.as_slice()), id % 2 == 0)
    }
}

impl Runtime {
    async fn local(output: &std::path::Path) -> Result<Self> {
        let db = OwnDb::connect_in_memory().await?;
        let coord = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [8; 20],
            std::num::NonZeroU16::new(6881),
        );
        Ok(Self {
            updates: Updates::loopback()?,
            db,
            downloads: Arc::new(tokio::sync::Mutex::new(coord)),
            directory: output.to_owned(),
        })
    }

    async fn observation(
        &self,
        feed: &Subscription,
        server: &Publisher,
        topics: &[String],
    ) -> Result<serde_json::Value> {
        let (requested, topic) = server.target(topics)?;
        let active = match &feed.cursor.request {
            None => -1,
            Some(url) => Url::parse(url)?
                .path()
                .trim_start_matches('/')
                .parse::<i32>()?,
        };
        let mut files = Vec::new();
        for (index, hash) in topics.iter().enumerate() {
            let mut digest = [0; 20];
            hex::decode_to_slice(hash, &mut digest)?;
            let selected = self.db.selected_files(&digest).await?;
            if !selected.is_empty() {
                assert_eq!(selected, HashSet::from([0]));
                files.push(index);
            }
        }
        let registered = self.db.get_active_downloads().await?.len();
        Ok(
            json!({"active":active,"requested":requested,"topic":topic,"files":files, "registered": registered}),
        )
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0039() -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let other = SigningIdentity::fixture("org.example.publisher")?;
    let editions = (0..4)
        .map(|i| server.signed(i, &owner))
        .collect::<Result<Vec<_>>>()?;
    let hashes = editions
        .iter()
        .map(|raw| Publication::try_from(raw.clone()).map(|edition| edition.topic()))
        .collect::<Result<Vec<_>>>()?;
    let subscribe = || Subscription::from_source(Publication::try_from(editions[0].clone())?);
    let directory = tempfile::tempdir()?;
    let runtime = Runtime::local(directory.path()).await?;
    let mut feed = subscribe()?;
    let mut trace = vec![json!({"state":runtime.observation(&feed,&server,&hashes).await?})];
    let mut checks = Vec::new();
    // Keep publishing through failures. Verify lifecycle after restarts,
    // stale or cyclic responses and the final version without a feed URL.
    for (candidate, response) in [
        (1, 1),
        (1, 2),
        (1, 3),
        (1, 4),
        (1, 5),
        (1, 6),
        (0, 0),
        (1, 0),
        (1, 0),
        (0, 0),
        (2, 3),
        (2, 0),
        (1, 0),
        (3, 0),
        (2, 0),
    ] {
        let raw = &editions[candidate];
        let status = if response == 1 {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        };
        let bytes = match response {
            2 => b"d4:infodee".to_vec(),
            3 => server.signed(candidate as u8, &other)?,
            4 => owner.sign(
                &server.edition(candidate as u8, Some(&owner.certificate_der()?), true)?,
                None,
                false,
            )?,
            5 => server.edition(candidate as u8, Some(&owner.certificate_der()?), false)?,
            6 => {
                let mut bytes = raw.clone();
                let position = bytes.windows(8).position(|v| v == b"edition-").unwrap();
                bytes[position] = b'E';
                bytes
            }
            _ => raw.clone(),
        };
        server.reply(status, bytes);
        let result = runtime.poll(&mut feed).await;
        checks.push((response, result));
        trace.push(json!({"action":"poll","args":[candidate,response],"state":runtime.observation(&feed,&server,&hashes).await?}));
        feed = subscribe()?.resume(&runtime.db).await?;
        trace.push(json!({"action":"restart","args":[],"state":runtime.observation(&feed,&server,&hashes).await?}));
    }
    conformance::trace(39, trace);
    for (response, result) in checks {
        if response == 0 {
            result?
        } else {
            assert!(result.is_err())
        }
    }
    Ok(())
}

#[tokio::test]
async fn manual_updates_never_imply_an_automatic_download_or_replace_a_file() -> Result<()> {
    let server = Publisher::listen().await?;
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("source.torrent");
    let output = directory.path().join("next.torrent");
    let root = server.edition(0, None, false)?;
    let next = server.edition(1, None, false)?;
    std::fs::write(&source, &root)?;
    assert!(Subscription::from_source(Publication::try_from(root)?).is_err());
    let client = Updates::loopback()?;
    server.reply(StatusCode::OK, next.clone());
    client.fetch(&source, &output).await?;
    assert_eq!(std::fs::read(&output)?, next);
    server.reply(StatusCode::OK, server.edition(2, None, false)?);
    assert!(client.fetch(&source, &output).await.is_err());
    assert_eq!(std::fs::read(&output)?, next);
    std::fs::write(&source, server.edition(0, None, true)?)?;
    assert!(client.fetch(&source, &output).await.is_err());
    assert_eq!(server.visits.lock().unwrap().requests.len(), 2);
    Ok(())
}

#[test]
fn parameter_append_keeps_opaque_queries_unambiguous_and_uses_the_full_v2_hash() -> Result<()> {
    let data = Dict(
        [
            (b"length".to_vec(), Int(1)),
            (b"pieces root".to_vec(), Bytes(vec![4; 32])),
        ]
        .into(),
    );
    let tree = Dict([(b"episode".to_vec(), Dict([(vec![], data)].into()))].into());
    let info = Dict(
        [
            (b"name".to_vec(), Bytes(b"series".to_vec())),
            (b"file tree".to_vec(), tree),
            (b"meta version".to_vec(), Int(2)),
            (b"piece length".to_vec(), Int(16384)),
            (
                b"update-url".to_vec(),
                Bytes(b"https://example.org/new?series=A%2FB#part".to_vec()),
            ),
        ]
        .into(),
    );
    let expected = hex::encode(sha2::Sha256::digest(serde_bencode::to_bytes(&info)?));
    let torrent = serde_bencode::to_bytes(&Dict(
        [
            (b"info".to_vec(), info),
            (b"piece layers".to_vec(), Dict(HashMap::new())),
        ]
        .into(),
    ))?;
    let publication = Publication::try_from(torrent)?;
    assert_eq!(
        publication.initial()?.as_str(),
        format!("https://example.org/new?series=A%2FB&info_hash={expected}")
    );
    for url in [
        "ftp://example.org/a",
        "https://user@host.example.org",
        "https://host.example.org/a?%69nfo_hash=x",
        "https://host.example.org/a?INFO_HASH=x",
    ] {
        assert!(publication.request(Some(url.as_bytes())).is_err());
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn a_blocked_output_preserves_the_current_feed_for_retry() -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let source = Publication::try_from(server.signed(0, &owner)?)?;
    let next = server.signed(1, &owner)?;
    let hash = Publication::try_from(next.clone())?.topic();
    let output = tempfile::tempdir()?;
    let outside = tempfile::tempdir()?;
    std::os::unix::fs::symlink(outside.path(), output.path().join(hash))?;
    let runtime = Runtime::local(output.path()).await?;
    let mut feed = Subscription::from_source(source)?;
    let first = feed.cursor.request.clone();
    server.reply(StatusCode::OK, next);
    assert!(runtime.poll(&mut feed).await.is_err());
    assert_eq!(feed.cursor.request, first);
    assert!(runtime.db.get_setting(&feed.key).await?.is_none());
    assert!(runtime.db.get_active_downloads().await?.is_empty());
    assert_eq!(std::fs::read_dir(outside.path())?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn an_unsigned_envelope_cannot_add_new_trackers_or_rotate_the_pin() -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let other = SigningIdentity::fixture("org.example.other")?;
    let local = Publication::try_from(server.signed(0, &owner)?)?;
    let feed = Subscription::from_source(local)?;
    let signed = server.signed(1, &owner)?;
    let extra = "http://127.0.0.1/announce";
    let edited = [
        format!("d8:announce{}:{extra}", extra.len()).as_bytes(),
        &signed[1..],
    ]
    .concat();
    let received = Publication::try_from(edited)?;
    assert_eq!(received.meta.tracker_url_tiers, vec![vec![extra]]);
    let client = crate::bep::bep_0036::FeedClient::for_tracker(&TrackerClient::new())?;
    // Production rejects an ordinary loopback continuation even though
    // this test publisher's fixture client can follow it.
    let ordinary = Publication::try_from(server.signed(2, &owner)?)?;
    let (_, blocked) = feed
        .successor(ordinary, &client)?
        .context("missing edition")?;
    assert!(blocked.request.is_none());
    let client = client.loopback();
    let (edition, cursor) = feed
        .successor(received, &client)?
        .context("missing edition")?;
    assert!(edition.tracker_url_tiers.is_empty());
    assert!(cursor.request.is_some());

    // The local publisher signed the content but the new originator did
    // not receive permission to continue this subscription.
    let changed = server.edition(2, Some(&other.certificate_der()?), false)?;
    let signed = owner.sign(&changed, None, true)?;
    let (_, cursor) = feed
        .successor(Publication::try_from(signed)?, &client)?
        .context("missing edition")?;
    assert!(cursor.request.is_none());
    Ok(())
}

#[tokio::test]
async fn starting_the_daemon_checks_each_subscription_once() -> Result<()> {
    let server = Publisher::listen().await?;
    let owner = SigningIdentity::fixture("org.example.publisher")?;
    let root = server.signed(0, &owner)?;
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("root.torrent");
    std::fs::write(&source, &root)?;
    let feed = Subscription::from_source(Publication::try_from(root)?)?;
    let runtime = Runtime::local(directory.path()).await?;
    server.reply(StatusCode::OK, server.signed(3, &owner)?);
    runtime
        .updates
        .follow(
            vec![source.clone(), source],
            runtime.directory,
            runtime.db.clone(),
            runtime.downloads,
        )
        .await?;
    let saved = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(json) = runtime.db.get_setting(&feed.key).await? {
                return Ok::<_, anyhow::Error>(json);
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await??;
    let cursor: super::super::Cursor = serde_json::from_str(&saved)?;
    assert!(cursor.request.is_none());
    assert_eq!(cursor.visited.len(), 2);
    assert_eq!(server.visits.lock().unwrap().requests.len(), 1);
    assert_eq!(runtime.db.get_active_downloads().await?.len(), 1);
    Ok(())
}

mod admission;
