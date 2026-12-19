mod contacts;
mod printed;
mod rpc;

mod selections;

use super::*;
use crate::bep::bep_0053::FileSelection;
#[test]
fn feed_indices_cannot_widen_to_all_files() {
    assert!(FileSelection::only([]).is_err());
    assert!(FileSelection::only([-1]).is_err());
    assert!(FileSelection::only([2, 0]).is_err());
}

use crate::{
    bep::{
        bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage},
        },
        bep_0044::MutableItem,
        bep_0049::tests::{CONTENT, torrent},
        bep_0052::metainfo::TorrentVersion,
        conformance::trace_model,
    },
    db::own::OwnDb,
    tracker::TrackerClient,
};
use anyhow::bail;
use futures::{SinkExt, StreamExt};
use serde_bencode::value::Value::{self, Bytes, Int};
use serde_json::json;
use std::{collections::HashMap, sync::Arc};
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{Duration, timeout},
};
use tokio_util::codec::Framed;

fn downloads(db: &OwnDb) -> Downloads {
    Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    )
}

async fn store(db: &OwnDb, links: HashMap<Vec<u8>, Value>) -> Result<[u8; 20]> {
    let meta = Metainfo::parse(&torrent(links)?)?;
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
    Ok(meta.info_hash)
}

/// A deterministic, signed BEP 44 response for the requested key and salt.
/// Recheck the signature just as the DHT adapter does on receipt.
struct Published(MutableItem);

impl Published {
    fn head(hash: [u8; 20], sequence: i64) -> Result<Self> {
        let data = [b"d2:ih20:".as_slice(), &hash, b"e"].concat();
        Ok(Self(MutableItem::sign(
            &[35; 32], b"feed", sequence, &data,
        )?))
    }

    fn uri(&self) -> String {
        format!(
            "magnet:?xs=urn:btpk:{}&s={}",
            hex::encode(self.0.public_key()),
            hex::encode(self.0.salt())
        )
    }
}

#[tonic::async_trait]
impl UpdateNetwork for Published {
    async fn newer(
        &self,
        key: [u8; 32],
        salt: &[u8],
        since: Option<i64>,
    ) -> Result<Option<MutableItem>> {
        if since.is_some_and(|n| n >= self.0.sequence()) {
            return Ok(None);
        }
        Ok(Some(MutableItem::verify(
            key,
            salt,
            self.0.sequence(),
            self.0.signature(),
            self.0.as_ref(),
        )?))
    }

    async fn listen(&self, _: [u8; 32], _: &[u8]) -> Result<watch::Receiver<Option<MutableItem>>> {
        bail!("unexpected subscription")
    }
    async fn announce(&self, _: &MutableItem) -> Result<usize> {
        bail!("unexpected publish")
    }
    async fn renew(&self, _: &MutableItem) -> Result<usize> {
        bail!("unexpected renewal")
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0049_history() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let mut coordinator = downloads(&db);
    let linked = |hash| Bytes(format!("magnet:?xt=urn:btih:{}", hex::encode(hash)).into_bytes());
    let embedded = Bytes(format!("magnet:?xs=urn:btpk:{}", "23".repeat(32)).into_bytes());
    let archive = (b"archive".to_vec(), Int(1));
    let older = b"archive next".to_vec();
    let hint = (b"bep46 source".to_vec(), embedded);
    let tail = store(&db, HashMap::from([archive.clone()])).await?;
    let first = store(&db, HashMap::from([archive, (older.clone(), linked(tail))])).await?;
    let prior = store(
        &db,
        HashMap::from([hint.clone(), (older.clone(), linked(first))]),
    )
    .await?;
    let mut events = vec![json!({"state":{"edition":0,"publisher":false,"archive":false}})];
    for swapped in [false, true] {
        let (prev, next) = if swapped {
            (first, prior)
        } else {
            (prior, first)
        };
        let head = store(
            &db,
            HashMap::from([
                hint.clone(),
                (b"prev".to_vec(), linked(prev)),
                (older.clone(), linked(next)),
            ]),
        )
        .await?;
        let editions = [head, prior, first, tail].map(hex::encode);
        for code in 0..16 {
            let previous = code % 2 == 1;
            let archives = (code / 2) % 4;
            let stale = code >= 8;
            let seq = events.len() as i64 * 2;
            let lookup = Published::head(head, seq)?;
            let uri = lookup.uri();
            let request = DistributedFeedRequest {
                reference: Some(Reference::Magnet(uri.clone())),
                previous: u32::from(previous),
                archives,
                ..Default::default()
            };
            let prepared = coordinator
                .sources()
                .prepare_feed(request, Some(&lookup))
                .await;
            if stale {
                let next = Published::head(prior, seq + 1)?;
                UpdateSource::try_from(uri.as_str())?
                    .latest(&next, &db)
                    .await?
                    .context("missing signed response")?;
            }
            let observed = match prepared {
                Ok(files) => files.apply(&mut coordinator).await,
                Err(error) => Err(error),
            };
            let (edition, publisher, archive) = match observed {
                Ok(report) => {
                    let index = editions
                        .iter()
                        .position(|hash| *hash == report.info_hash)
                        .context("unexpected feed identity")?;
                    (
                        index + 1,
                        report.update_source.as_ref() == Some(&uri),
                        report.archive,
                    )
                }
                Err(_) => (0, false, false),
            };
            events.push(json!({"action":"resolve","args":[previous,archives,swapped,stale],"state":{"edition":edition,"publisher":publisher,"archive":archive}}));
        }
    }
    trace_model("bep_0049_history", 49, events);
    Ok(())
}

#[tokio::test]
async fn bep_0049_local_inspection_does_not_admit_files() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let mut coordinator = downloads(&db);
    let directory = tempfile::tempdir()?;
    let bytes = torrent(HashMap::new())?;
    let hash = Metainfo::parse(&bytes)?.info_hash;
    let input = tempfile::NamedTempFile::new()?;
    std::fs::write(input.path(), bytes)?;
    let request = DistributedFeedRequest {
        reference: Some(Reference::TorrentPath(
            input.path().to_string_lossy().into_owned(),
        )),
        ..Default::default()
    };
    let observed = coordinator
        .sources()
        .prepare_feed(request.clone(), None::<&Published>)
        .await?
        .apply(&mut coordinator)
        .await?;
    assert_eq!(observed.items.len(), 2);
    assert!(observed.download_ids.is_empty());
    for (file_indices, archives) in [
        (vec![0, 1], 0),
        (vec![0, 3], 0),
        (vec![-1], 0),
        (vec![0], u32::MAX),
    ] {
        let invalid = DistributedFeedRequest {
            file_indices,
            archives,
            output_directory: Some(directory.path().to_string_lossy().into_owned()),
            ..request.clone()
        };
        assert!(
            coordinator
                .sources()
                .prepare_feed(invalid, None::<&Published>)
                .await
                .is_err()
        );
    }
    assert!(db.selected_files(&hash).await?.is_empty());
    assert_eq!(std::fs::read_dir(directory.path())?.count(), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0049_transfer() -> Result<()> {
    // A mixed request must leave both empty and existing registrations alone.
    transfer(&[
        (&[], &[], false),
        (&[0], &[], false),
        (&[], &[1], true),
        (&[0], &[2], true),
        (&[0], &[0, 2], true),
        (&[], &[2], true),
        (&[], &[2], true),
        (&[0], &[0, 2], true),
        (&[0], &[], true),
        (&[], &[], true),
    ])
    .await?;
    // Both original indices are eligible under the repeated so parameters.
    transfer(&[
        (&[0, 2], &[], false),
        (&[0, 2], &[2], false),
        (&[0, 1, 2], &[0, 1], true),
        (&[0, 2], &[2, 0], true),
        (&[0, 2], &[0, 2], true),
    ])
    .await
}

async fn transfer(requests: &[(&[i32], &[i32], bool)]) -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = store(&db, HashMap::new()).await?;
    let mut coordinator = downloads(&db);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let dir = tempfile::tempdir()?;
    let uri = format!(
        "magnet:?xt=urn:btih:{}&x.pe={}",
        hex::encode(hash),
        listener.local_addr()?
    );
    let mut events = vec![
        json!({"state":{"active":db.selected_files(&hash).await?,"added":0,"displayed":[],"rejected":false}}),
    ];
    // Delay the peer's replies until all requests have been admitted. A
    // repeated request must add no downloads and every item keeps its index.
    for &(selected, requested, download) in requests {
        let mut link = uri.clone();
        for index in selected {
            link.push_str(&format!("&so={index}"));
        }
        let request = DistributedFeedRequest {
            reference: Some(Reference::Magnet(link)),
            output_directory: download.then(|| dir.path().to_string_lossy().into_owned()),
            file_indices: requested.to_vec(),
            ..Default::default()
        };
        let result = match coordinator
            .sources()
            .prepare_feed(request, None::<&Published>)
            .await
        {
            Ok(selection) => selection.apply(&mut coordinator).await,
            Err(error) => Err(error),
        };
        let rejected = result.is_err();
        let observed = result.unwrap_or_default();
        let displayed = observed
            .items
            .iter()
            .map(|item| item.file_index)
            .collect::<Vec<_>>();
        events.push(
            json!({"action":"select","args":[selected,requested,download],"state":{
                "active":db.selected_files(&hash).await?,
                "added":observed.download_ids.len(),"displayed":displayed,"rejected":rejected
            }}),
        );
    }
    trace_model("bep_0049_transfer", 49, events);
    timeout(Duration::from_secs(10), async {
        let (mut stream, _) = listener.accept().await?;
        let offer = Handshake::read(&mut stream).await?;
        let reply = Handshake::new(hash, [9; 20]);
        reply.accept(&offer, None)?;
        reply.write(&mut stream).await?;
        let mut wire = Framed::new(stream, PeerCodec::default());
        wire.send(PeerMessage::HaveAll).await?;
        wire.send(PeerMessage::Unchoke).await?;
        let mut needed = HashSet::from([0, 2]);
        while !needed.is_empty() {
            let msg = wire.next().await.context("peer disconnected")??;
            if let PeerMessage::Request {
                index,
                begin,
                length,
            } = msg
            {
                assert_eq!((begin, length), (0, 4));
                assert!(needed.remove(&index), "unexpected request for {index}");
                wire.send(PeerMessage::Piece {
                    index,
                    begin,
                    data: CONTENT[index as usize].to_vec(),
                })
                .await?;
            }
        }
        for job in coordinator.active_downloads.values_mut() {
            (&mut job.task).await?;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    let edition = dir.path().join(hex::encode(hash));
    assert_eq!(std::fs::read_dir(&edition)?.count(), 2);
    for i in [0, 2] {
        assert_eq!(
            std::fs::read(edition.join(format!("{i}-release.torrent")))?,
            CONTENT[i]
        );
    }
    Ok(())
}

mod admission;
