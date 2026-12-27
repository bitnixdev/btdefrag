mod polling;
mod publication;
mod topic;
use super::*;
use crate::{
    bep::{bep_0052::metainfo::TorrentVersion, conformance},
    swarm::downloads::Downloads,
    tracker::TrackerClient,
};
use btdefrag_proto::btdefrag::PublishUpdateRequest;
use futures::StreamExt;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::sync::{Arc, Mutex};
use tokio::{
    sync::watch,
    time::{self, Duration},
};

const KEY: &str = "8543d3e6115f0f98c944077a4493dcd543e49c739fd998550a1f614ab36ed63e";
const PLAIN: &str = "cc3f9d90b572172053626f9980ce261a850d050b";
const SALTED: &str = "59ee7c2cb9b4f7eb1986ee2d18fd2fdb8a56554f";
const SEED: [u8; 32] = [7; 32];

#[test]
fn official_targets_and_original_selection_survive_uri_round_trip() -> Result<()> {
    for (salt, expected) in [("", PLAIN), ("&s=", PLAIN), ("&s=6E", SALTED)] {
        let link = format!(
            "magnet:?xs=urn:btpk:{KEY}{salt}&so=1&x.pe=127.0.0.1:7&tr=https://tracker.invalid/secret"
        );
        let source = UpdateSource::try_from(link.as_str())?;
        assert_eq!(hex::encode(source.target()), expected);
        assert!(!source.as_magnet().contains("secret"));
        assert!(!source.as_magnet().contains("127.0.0.1"));
        assert_eq!(
            UpdateSource::try_from(source.as_magnet().as_str())?.target(),
            source.target()
        );
        let magnet = source.link([9; 20])?;
        assert_eq!(magnet.wire_hash(), [9; 20]);
        assert!(magnet.trackers().eq(["https://tracker.invalid/secret"]));
        assert!(magnet.peers().eq(["127.0.0.1:7"]));
        let selected = FileSelection::try_from(&magnet)?;
        assert!(selected.permits(1, 2)?);
        assert!(!selected.permits(0, 2)?);
    }
    for invalid in [
        "&xt=urn:btih:abc",
        "&so=2-1",
        "&x.pe=localhost",
        "&s=1",
        "&s=FF&s=00",
    ] {
        let text = format!("magnet:?xs=urn:btpk:{KEY}{invalid}");
        assert!(UpdateSource::try_from(text.as_str()).is_err());
    }
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0046_source() -> Result<()> {
    let valid = format!("xs=urn:btpk:{KEY}");
    let mut run = vec![json!({"state":{"target":0}})];
    for (key, topic) in [
        valid.clone(),
        format!("xs=URN%3Abtpk%3A{}", KEY.to_uppercase()),
        format!("{valid}&{valid}"),
        format!("{valid}&xs=urn:btpk:{}", "ff".repeat(32)),
        format!("xs=urn:btpk:{}", &KEY[..62]),
        format!("xt=urn:btpk:{KEY}"),
        format!("xs=urn:other:{KEY}"),
    ]
    .iter()
    .enumerate()
    {
        for (salt, query) in [
            String::new(),
            "&s=".into(),
            "&s=6e".into(),
            format!("&s={}", "ff".repeat(64)),
            format!("&s={}", "ff".repeat(65)),
            "&s=0g".into(),
            "&s=6e&s=00".into(),
        ]
        .iter()
        .enumerate()
        {
            let text = format!("magnet:?{topic}{query}");
            let target =
                UpdateSource::try_from(text.as_str()).map_or(0, |source| {
                    match hex::encode(source.target()).as_str() {
                        PLAIN => 1,
                        SALTED => 2,
                        other
                            if other
                                == hex::encode(
                                    Sha1::new()
                                        .chain_update(hex::decode(KEY).unwrap())
                                        .chain_update([255; 64])
                                        .finalize(),
                                ) =>
                        {
                            3
                        }
                        _ => 4,
                    }
                });
            run.push(json!({"action":"parse","args":[key,salt],"state":{"target":target}}));
        }
    }
    conformance::trace_model("bep_0046_source", 46, run);
    Ok(())
}

fn topic(hash: [u8; 20]) -> Vec<u8> {
    [b"d2:ih20:".as_slice(), &hash, b"e"].concat()
}

fn sample(seq: i64, hash: [u8; 20]) -> Result<MutableItem> {
    MutableItem::sign(&SEED, b"salt", seq, &topic(hash))
}

fn source(selected: &str) -> Result<UpdateSource> {
    let key = sample(0, [0; 20])?.public_key();
    let uri = format!(
        "magnet:?xs=urn:btpk:{}&s=73616c74{selected}",
        hex::encode(key)
    );
    UpdateSource::try_from(uri.as_str())
}

fn delivery(seq: i64, number: u8, code: u8) -> Result<MutableItem> {
    let data = [number; 20];
    let wire = match code {
        1 => [b"d2:ih20:".as_slice(), &data, b"1:xi0ee"].concat(),
        2 => return MutableItem::sign(&[8; 32], b"salt", seq, &topic(data)),
        3 => return MutableItem::sign(&SEED, b"else", seq, &topic(data)),
        4 => {
            let valid = sample(seq, data)?;
            let mut signature = valid.signature();
            signature[0] ^= 1;
            return MutableItem::verify(
                valid.public_key(),
                valid.salt(),
                seq,
                signature,
                valid.as_ref(),
            );
        }
        5 => b"de".to_vec(),
        6 => [b"d2:ih19:".as_slice(), &data[..19], b"e"].concat(),
        7 => b"d2:ihi20ee".to_vec(),
        8 => [b"d2:ih21:".as_slice(), &data, b"xe"].concat(),
        _ => topic(data),
    };
    MutableItem::sign(&SEED, b"salt", seq, &wire)
}

async fn snapshot(source: &UpdateSource, db: &OwnDb) -> Result<(i64, u8)> {
    let head = source.saved(db).await?;
    Ok(head.map_or((-1, 0), |saved| {
        (saved.sequence(), saved.magnet().wire_hash()[0])
    }))
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046() -> Result<()> {
    let source = source("")?;
    for first in [1, 2] {
        let db = OwnDb::connect_in_memory().await?;
        let (sequence, topic) = snapshot(&source, &db).await?;
        let mut run = vec![json!({"state":{"sequence":sequence,"topic":topic}})];
        for sequence in [0, 1, 0, 2, 1] {
            for topic in [first, 3 - first] {
                for code in (0..=8).rev() {
                    let before = source.saved(&db).await?.map(|head| head.item);
                    let candidate = delivery(sequence, topic, code);
                    let authentic = candidate
                        .as_ref()
                        .is_ok_and(|item| source.authenticate(item.clone()).is_ok());
                    let refused = match candidate {
                        Ok(item) => source.accept(&db, item).await.is_err(),
                        Err(_) => true,
                    };
                    let stored = source.saved(&db).await?.map(|head| head.item);
                    let extended = stored
                        .as_ref()
                        .is_some_and(|item| item.as_ref().ends_with(b"1:xi0ee"));
                    let after = snapshot(&source, &db).await?;
                    run.push(json!({"action":"reply","args":[sequence,topic,code],"state":{
                        "sequence":after.0,"topic":after.1,"changed":before!=stored,"authentic":authentic,"extended":extended,"refused":refused
                    }}));
                }
            }
        }
        conformance::trace(46, run);
    }
    Ok(())
}

#[tokio::test]
async fn restart_and_concurrent_delivery_keep_the_latest_signature() -> Result<()> {
    let source = source("")?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("updates.sqlite");
    let db = OwnDb::connect(&path).await?;
    let (older, newer) = tokio::join!(
        source.accept(&db, sample(0, [1; 20])?),
        source.accept(&db, sample(8, [2; 20])?)
    );
    older?;
    newer?;
    drop(db);
    let reopened = OwnDb::connect(&path).await?;
    let delayed = source.accept(&reopened, sample(1, [3; 20])?).await?;
    assert_eq!(delayed.sequence(), 8);
    assert_eq!(delayed.magnet().wire_hash(), [2; 20]);
    assert!(source.accept(&reopened, sample(8, [4; 20])?).await.is_err());
    assert_eq!(snapshot(&source, &reopened).await?, (8, 2));
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
enum Operation {
    Get(Option<i64>),
    Put(MutableItem),
    Renew(MutableItem),
}

#[derive(Clone)]
struct FakeNetwork {
    pending: Option<tokio::sync::mpsc::UnboundedSender<publication::Put>>,
    answer: Arc<Mutex<Option<MutableItem>>>,
    calls: Arc<Mutex<Vec<Operation>>>,
    push: watch::Sender<Option<MutableItem>>,
}

impl FakeNetwork {
    fn empty() -> Self {
        Self {
            pending: None,
            answer: Default::default(),
            calls: Default::default(),
            push: watch::channel(None).0,
        }
    }

    fn drain(&self) -> Vec<Operation> {
        self.calls.lock().unwrap().drain(..).collect()
    }

    fn observations(&self) -> Value {
        let mut get = false;
        let mut put = false;
        let mut refresh = false;
        for call in self.drain() {
            match call {
                Operation::Get(_) => get = true,
                Operation::Put(_) => put = true,
                Operation::Renew(_) => refresh = true,
            }
        }
        json!({"get":get,"put":put,"refresh":refresh})
    }

    fn session(&self, db: &OwnDb) -> Updates<Self> {
        let coordinator = Downloads::new(
            db.clone(),
            Arc::new(TrackerClient::new()),
            Default::default(),
            [1; 20],
            std::num::NonZeroU16::new(6881),
        );
        Updates::new(
            self.clone(),
            db.clone(),
            Arc::new(tokio::sync::Mutex::new(coordinator)),
        )
    }
}

#[tonic::async_trait]
impl UpdateNetwork for FakeNetwork {
    async fn newer(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>> {
        assert_eq!(key, sample(0, [0; 20])?.public_key());
        assert_eq!(salt, b"salt");
        self.calls.lock().unwrap().push(Operation::Get(since));
        Ok(self.answer.lock().unwrap().clone())
    }
    async fn listen(
        &self,
        key: [u8; 32],
        salt: &[u8],
    ) -> Result<watch::Receiver<Option<MutableItem>>> {
        assert_eq!(key, sample(0, [0; 20])?.public_key());
        let latest = self.push.borrow();
        assert_eq!(
            salt,
            latest
                .as_ref()
                .map_or(b"salt".as_slice(), MutableItem::salt)
        );
        Ok(self.push.subscribe())
    }
    async fn announce(&self, item: &MutableItem) -> Result<usize> {
        self.calls
            .lock()
            .unwrap()
            .push(Operation::Put(item.clone()));
        if let Some(held) = &self.pending {
            let (result, reply) = tokio::sync::oneshot::channel();
            held.send(publication::Put {
                item: item.clone(),
                result,
            })
            .map_err(|_| anyhow::anyhow!("put observer dropped"))?;
            return reply.await?;
        }
        Ok(3)
    }
    async fn notify(&self, item: &MutableItem) {
        self.push.send_replace(Some(item.clone()));
    }
    async fn renew(&self, item: &MutableItem) -> Result<usize> {
        self.calls
            .lock()
            .unwrap()
            .push(Operation::Renew(item.clone()));
        Ok(1)
    }
}

async fn registered(db: &OwnDb, private: bool) -> Result<[u8; 20]> {
    let mut info=b"d5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beee4:name3:set12:piece lengthi4e6:pieces20:".to_vec();
    info.extend(Sha1::digest(b"ab"));
    if private {
        info.extend(b"7:privatei1e")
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
    Ok(hash)
}

fn request(item: &MutableItem) -> Result<PublishUpdateRequest> {
    Ok(PublishUpdateRequest {
        uri: source("")?.as_magnet(),
        sequence: item.sequence(),
        value: item.as_ref().to_vec(),
        signature: item.signature().to_vec(),
    })
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_selection() -> Result<()> {
    for first in 0..=2 {
        let db = OwnDb::connect_in_memory().await?;
        let public = registered(&db, false).await?;
        let secret = registered(&db, true).await?;
        let dir = tempfile::tempdir()?;
        let store = FakeNetwork::empty();
        let updates = store.session(&db);
        let mut run = vec![json!({"state":{"selected":db.selected_files(&public).await?}})];
        for (seq, (private, requested)) in [
            (true, 2),
            (false, 3),
            (false, first),
            (true, 0),
            (false, first),
            (false, 1),
            (false, 2),
            (false, 3),
            (true, 1),
            (false, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let suffix = ["&so=0", "&so=1", "", "&so=2"][requested];
            let hash = if private { secret } else { public };
            *store.answer.lock().unwrap() = Some(sample(seq as i64, hash)?);
            let result = updates.once(source(suffix)?, dir.path()).await;
            let selected = db.selected_files(&public).await?;
            assert!(db.selected_files(&secret).await?.is_empty());
            assert!(!dir.path().join(hex::encode(secret)).exists());
            run.push(
                json!({"action":"resolve","args":[private,requested],"state":{
                    "selected":selected,
                    "rejected":result.is_err(),
                    "created":result.map_or(0,|ids|ids.len()),
                }}),
            );
        }
        conformance::trace_model("bep_0046_selection", 46, run);
    }
    Ok(())
}

// Keep SQLite pool acquisition on real time, only advancing Tokio's clock
// while the subscription is suspended at a yield or waiting for the next tick.
async fn advance(minutes: u64) {
    time::pause();
    time::advance(Duration::from_secs(minutes * 60)).await;
    time::resume();
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_clock() -> Result<()> {
    for publisher in [false, true] {
        let db = OwnDb::connect_in_memory().await?;
        let hash = registered(&db, false).await?;
        let item = sample(0, hash)?;
        let store = FakeNetwork::empty();
        let dir = tempfile::tempdir()?;
        let mut run = vec![json!({"state":store.observations()})];
        let updates = store.session(&db);
        let mut stream = if publisher {
            updates.publish(request(&item)?).await?
        } else {
            updates.follow(source("&so=1")?, dir.path().into()).await?
        };
        let first = stream.next().await.unwrap()?;
        assert_eq!(first.warning.is_empty(), publisher);
        run.push(json!({"action":"start","args":[publisher,0],"state":store.observations()}));
        for tick in 1..=8 {
            if !publisher && tick == 2 {
                store.push.send_replace(Some(item.clone()));
                let received = stream.next().await.unwrap()?;
                assert_eq!(received.info_hash, hex::encode(hash));
                assert_eq!(received.download_ids.len(), 1);
                run.push(json!({"action":"push","args":[],"state":store.observations()}));
            }
            // Wake a minute late for the first renewal, then on schedule.
            // A delayed task must not move the next hourly boundary.
            advance(match tick {
                4 => 16,
                5 => 14,
                _ => 15,
            })
            .await;
            let next = time::timeout(Duration::from_millis(250), stream.next()).await;
            if let Ok(Some(report)) = next {
                let report = report?;
                if report.warning.is_empty() {
                    assert_eq!(report.info_hash, hex::encode(hash));
                } else {
                    assert_eq!((publisher, tick), (false, 1));
                }
            }
            run.push(json!({"action":"tick","args":[0,0],"state":store.observations()}));
        }
        drop(stream);
        advance(60).await;
        assert!(store.drain().is_empty());
        assert_eq!(store.push.receiver_count(), 0);
        conformance::trace_model("bep_0046_clock", 46, run);
    }
    Ok(())
}

#[tokio::test]
async fn publish_requires_exact_signed_public_metadata_and_stops_when_superseded() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let public = registered(&db, false).await?;
    let private = registered(&db, true).await?;
    let first = sample(2, public)?;
    let store = FakeNetwork::empty();
    let invalid = sample(3, private)?;
    let mut tampered = request(&first)?;
    tampered.value[8] ^= 1;
    for denied in [
        request(&invalid)?,
        request(&sample(3, [0; 20])?)?,
        tampered,
        request(&delivery(3, 1, 5)?)?,
        request(&delivery(3, 1, 2)?)?,
    ] {
        assert!(store.session(&db).publish(denied).await.is_err());
        assert!(source("")?.saved(&db).await?.is_none());
        assert!(store.drain().is_empty());
    }
    let mut stream = store.session(&db).publish(request(&first)?).await?;
    assert_eq!(stream.next().await.unwrap()?.storage_replies, Some(3));
    assert_eq!(store.drain(), [Operation::Put(first.clone())]);
    advance(60).await;
    assert_eq!(stream.next().await.unwrap()?.storage_replies, Some(1));
    assert_eq!(store.drain(), [Operation::Renew(first)]);
    assert!(
        store
            .session(&db)
            .publish(request(&sample(1, public)?)?)
            .await
            .is_err()
    );
    source("")?.accept(&db, sample(3, public)?).await?;
    advance(60).await;
    assert!(stream.next().await.unwrap().is_err());
    assert!(stream.next().await.is_none());
    assert!(store.drain().is_empty());
    Ok(())
}

#[tokio::test]
async fn get_uses_saved_sequence_and_rejects_racing_rollbacks() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let first = sample(0, registered(&db, false).await?)?;
    let store = FakeNetwork::empty();
    *store.answer.lock().unwrap() = Some(first);
    let source = source("")?;
    let original = source.latest(&store, &db).await?.unwrap();
    assert_eq!(store.drain(), [Operation::Get(None)]);
    let next = sample(4, [3; 20])?;
    source.accept(&db, next.clone()).await?;
    assert!(source.require_current(&db, &original).await.is_err());
    assert_eq!(source.latest(&store, &db).await?.unwrap().item, next);
    assert_eq!(store.drain(), [Operation::Get(Some(4))]);
    Ok(())
}

fn service(
    dht: Option<crate::bep::bep_0005::node::DhtHandle>,
    db: &OwnDb,
) -> crate::api::BtDefragRpc {
    use crate::api::{BtDefragRpc, ServerState};
    let tracker = Arc::new(TrackerClient::new());
    let coordinator = Downloads::new(
        db.clone(),
        tracker.clone(),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let state = ServerState {
        scans: (Default::default(), tokio::sync::broadcast::channel(16).0),
        dht,
        tracker_client: tracker,
        bitmagnet: None,
        own_db: Some(db.clone()),
        file_store: None,
        command_tx: None,
        downloads: Some(Arc::new(tokio::sync::Mutex::new(coordinator))),
    };
    BtDefragRpc {
        state: Arc::new(tokio::sync::RwLock::new(state)),
    }
}

#[tokio::test]
async fn disabled_dht_does_not_consume_or_publish() -> Result<()> {
    use btdefrag_proto::btdefrag::{
        DownloadMagnetRequest, FollowUpdateRequest, bt_defrag_server::BtDefrag,
    };
    use tonic::{Code, Request};
    let db = OwnDb::connect_in_memory().await?;
    let item = sample(0, registered(&db, false).await?)?;
    let server = service(None, &db);
    let uri = source("")?.as_magnet();
    let follow = server
        .follow_update(Request::new(FollowUpdateRequest {
            uri: uri.clone(),
            output_directory: ".".into(),
        }))
        .await;
    let once = server
        .download_magnet(Request::new(DownloadMagnetRequest {
            uri,
            output_directory: ".".into(),
        }))
        .await;
    let send = server.publish_update(Request::new(request(&item)?)).await;
    for code in [
        follow.err().unwrap().code(),
        once.err().unwrap().code(),
        send.err().unwrap().code(),
    ] {
        assert_eq!(code, Code::Unavailable);
    }
    assert!(source("")?.saved(&db).await?.is_none());
    Ok(())
}

// Three separate BEP 5 actors on loopback, two independent SQLite databases.
// Observe only signed items and files selected through the production RPCs.
#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0046_rpc_loopback() -> Result<()> {
    use crate::bep::bep_0005::node::DhtNode;
    use btdefrag_proto::btdefrag::{
        DownloadMagnetRequest, FollowUpdateRequest, bt_defrag_server::BtDefrag,
    };
    use tokio::net::UdpSocket;
    use tokio_util::sync::CancellationToken;
    use tonic::Request;

    let stop = CancellationToken::new();
    let _guard = stop.clone().drop_guard();
    let socket = UdpSocket::bind("127.0.0.1:0").await?;
    let addr = socket.local_addr()?;
    let (_storage, _) = DhtNode::start_with_socket(socket, stop.clone()).await?;
    let writer = DhtNode::start("127.0.0.1:0".parse()?, stop.clone()).await?;
    let reader = DhtNode::start("127.0.0.1:0".parse()?, stop).await?;
    for client in [&writer, &reader] {
        client.add_bootstrap_node(addr).await?;
        time::timeout(Duration::from_secs(4), async {
            while client
                .bootstrap_contacts()
                .await?
                .into_iter()
                .next()
                .is_none()
            {
                time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    }
    let db = OwnDb::connect_in_memory().await?;
    let peer_db = OwnDb::connect_in_memory().await?;
    let hash = registered(&db, false).await?;
    assert_eq!(registered(&peer_db, false).await?, hash);
    let item = sample(0, hash)?;
    let mut overlay = writer.subscribe(item.public_key(), item.salt()).await?;
    let publisher = service(Some(writer), &db);
    let mut publication = publisher
        .publish_update(Request::new(request(&item)?))
        .await?
        .into_inner();
    let notice = time::timeout(Duration::from_secs(5), publication.next())
        .await?
        .unwrap()?;
    assert!(notice.storage_replies.is_some_and(|count| count > 0));
    assert_eq!(notice.info_hash, hex::encode(hash));
    time::timeout(Duration::from_secs(3), overlay.changed()).await??;
    assert_eq!(*overlay.borrow(), Some(item.clone()));
    let consumer = service(Some(reader), &peer_db);
    assert!(source("")?.saved(&peer_db).await?.is_none());
    let dir = tempfile::tempdir()?;
    let output = dir.path().to_str().unwrap().to_owned();
    let mut run = vec![json!({"state":{"selected":peer_db.selected_files(&hash).await?}})];
    for (continuous, requested) in [(false, 1), (true, 0), (false, 1)] {
        let uri = format!("{}&so={requested}", notice.uri);
        let output_directory = output.clone();
        let ids = if continuous {
            let request = Request::new(FollowUpdateRequest {
                uri,
                output_directory,
            });
            let mut stream = consumer.follow_update(request).await?.into_inner();
            let ready = time::timeout(Duration::from_secs(5), stream.next())
                .await?
                .unwrap()?;
            assert_eq!(ready.info_hash, notice.info_hash);
            ready.download_ids
        } else {
            let request = Request::new(DownloadMagnetRequest {
                uri,
                output_directory,
            });
            time::timeout(Duration::from_secs(5), consumer.download_magnet(request))
                .await??
                .into_inner()
                .download_ids
        };
        assert_eq!(source("")?.saved(&peer_db).await?.unwrap().item, item);
        run.push(json!({"action":"resolve","args":[false,requested],"state":{
            "selected":peer_db.selected_files(&hash).await?,
            "created":ids.len(),
        }}));
    }
    conformance::trace_model("bep_0046_selection", 46, run);
    Ok(())
}
