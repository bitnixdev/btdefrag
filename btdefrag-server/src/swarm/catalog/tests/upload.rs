//! FAST requests on a live seed before and after replacing its source.
use super::*;
use crate::{
    bep::{
        bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage},
        },
        bep_0004::{Capabilities, PeerProtocol},
        conformance::trace_model,
    },
    swarm::transport::PeerStream,
};
use futures::{SinkExt, StreamExt};
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};
use tokio_util::codec::Framed;

const DATA: &[u8] = b"payload";

/// Neither a port forward nor a download is needed. The only peer in the
/// tracker response waits for the seed to open the stream.
#[tokio::test]
async fn idle_seed_dials_a_tracker_peer_and_serves_the_first_request() -> Result<()> {
    outbound_seed(0, 1, 0).await
}

#[tokio::test]
async fn partial_seed_advertises_only_verified_pieces_and_uploads_before_completion() -> Result<()>
{
    // Protocol 3 from bep_0003_upload. Only file a and its padding are
    // available. File b is missing, so the second piece must stay clear.
    outbound_seed(3, 2, 3).await
}

async fn outbound_seed(protocol: u8, total: u32, left: u64) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Announce {
        left: u64,
    }
    use axum::extract::Query;
    let dir = TempDir::new()?;
    let peer = TcpListener::bind("127.0.0.1:0").await?;
    let port = peer.local_addr()?.port();
    let tracker = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/announce", tracker.local_addr()?);
    let (reports, mut announced) = mpsc::unbounded_channel();
    let route = axum::routing::get(move |Query(report): Query<Announce>| {
        let _ = reports.send(report.left);
        async move {
            [
                b"d8:completei3e10:incompletei1e8:intervali300e5:peers6:\x7f\0\0\x01".as_slice(),
                &port.to_be_bytes(),
                b"e",
            ]
            .concat()
        }
    });
    let server = tokio::spawn(async move {
        axum::serve(tracker, axum::Router::new().route("/announce", route)).await
    });
    let Dict(mut fields) = serde_bencode::from_bytes(&metainfo(protocol)?)? else {
        unreachable!()
    };
    fields.insert(b"announce".to_vec(), Bytes(url.into_bytes()));
    let raw = serde_bencode::to_bytes(&Dict(fields))?;
    let hash = Metainfo::parse(&raw)?.info_hash;
    let path = dir.path().join("outbound.torrent");
    std::fs::write(&path, raw)?;
    std::fs::write(dir.path().join("a"), DATA)?;
    let mut catalog = test_catalog().await;
    catalog.listen_port = std::num::NonZeroU16::new(6881);
    let (tx, _rx) = mpsc::channel(32);
    let added = catalog
        .add_torrent(path.to_str().unwrap(), dir.path().to_str(), tx)
        .await?;
    assert_eq!((added.pieces_have, added.pieces_total), (1, total));
    let (mut stream, _) = timeout(Duration::from_secs(9), peer.accept())
        .await
        .context("idle seed never dialed")??;
    assert_eq!(announced.try_recv()?, left);
    timeout(Duration::from_secs(2), async {
        assert!(Handshake::read(&mut stream).await?.identifies(&hash));
        Handshake::new(hash, [9; 20])
            .advertising([0; 8].into())
            .write(&mut stream)
            .await?;
        let mut wire = Framed::new(stream, PeerCodec::default());
        assert_eq!(
            wire.next().await.unwrap()?,
            PeerMessage::Bitfield {
                bitfield: vec![128]
            }
        );
        wire.send(PeerMessage::Interested).await?;
        assert_eq!(wire.next().await.unwrap()?, PeerMessage::Unchoke);
        wire.send(PeerMessage::Request {
            index: 0,
            begin: 0,
            length: DATA.len() as u32,
        })
        .await?;
        assert_eq!(
            wire.next().await.unwrap()?,
            PeerMessage::Piece {
                index: 0,
                begin: 0,
                data: DATA.to_vec()
            }
        );
        loop {
            let swarm = catalog.routes.snapshot(&hash).await.unwrap();
            let report = swarm.tracker.unwrap();
            assert_eq!((report.seeders, report.leechers), (3, 1));
            let [row] = swarm.peers.as_slice() else {
                panic!("expected one outbound peer")
            };
            assert_eq!(row.address, Some(peer.local_addr()?.to_string()));
            assert!(!row.inbound);
            if row.uploaded > 0 {
                assert!(row.interested);
                assert_eq!(row.uploaded, DATA.len() as u64);
                assert!(row.upload_rate > 0);
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("seed delayed the first upload")??;
    catalog.stop_torrent(&hash).await?;
    // Three tracker-reported seeds are not a directly observed full peer.
    timeout(Duration::from_secs(3), async {
        loop {
            let row = catalog.db.get_torrent_info(&hash).await?.unwrap();
            if row.uploaded > 0 {
                assert_eq!((row.uploaded, row.downloaded), (DATA.len() as i64, 0));
                assert!(row.last_upload_at.is_some());
                assert_eq!(row.last_download_at, None);
                assert_eq!(row.last_seeder_seen_at, None);
                return Ok::<_, anyhow::Error>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    server.abort();
    Ok(())
}

fn file(name: &[u8], size: usize, pad: bool) -> Value {
    let mut fields = HashMap::from([
        (b"path".to_vec(), List(vec![Bytes(name.to_vec())])),
        (b"length".to_vec(), Int(size as i64)),
    ]);
    if pad {
        fields.insert(b"attr".to_vec(), Bytes(vec![b'p']));
    }
    Dict(fields)
}

fn metainfo(protocol: u8) -> Result<Vec<u8>> {
    let mut info = HashMap::from([
        (b"name".to_vec(), Bytes(b"a".to_vec())),
        (b"piece length".to_vec(), Int(16384)),
    ]);
    if protocol < 2 {
        info.insert(b"length".to_vec(), Int(DATA.len() as i64));
        let key = if protocol == 0 {
            b"pieces".as_slice()
        } else {
            b"root hash"
        };
        info.insert(key.to_vec(), Bytes(sha1_hash(DATA).to_vec()));
    } else {
        info.insert(b"name".to_vec(), Bytes(b"set".to_vec()));
        info.insert(b"meta version".to_vec(), Int(2));
        let mut tree = HashMap::from([(vec![b'a'], v2_leaf(DATA))]);
        if protocol >= 3 {
            tree.insert(vec![b'b'], v2_leaf(b"end"));
            let mut padded = DATA.to_vec();
            padded.resize(16384, 0);
            info.insert(
                b"files".to_vec(),
                List(vec![
                    file(b"a", DATA.len(), false),
                    file(b"pad", 16384 - DATA.len(), true),
                    file(b"b", 3, false),
                ]),
            );
            info.insert(
                b"pieces".to_vec(),
                Bytes([sha1_hash(&padded), sha1_hash(b"end")].concat()),
            );
        }
        info.insert(b"file tree".to_vec(), Dict(tree));
    }
    Ok(serde_bencode::to_bytes(&Dict(
        [
            (b"info".to_vec(), Dict(info)),
            (b"piece layers".to_vec(), Dict(HashMap::new())),
        ]
        .into(),
    ))?)
}

async fn probe(protocol: u8, events: &mut Vec<serde_json::Value>) -> Result<()> {
    let dir = TempDir::new()?;
    let path = |name: &str| dir.path().join(name);
    let raw = metainfo(protocol)?;
    let meta = Metainfo::parse(&raw)?;
    let hash = meta.info_hash;
    let wire_hash = if protocol == 4 {
        meta.v2().unwrap().identity_bytes()[..20].try_into()?
    } else {
        hash
    };
    std::fs::write(path("fixture.torrent"), raw)?;
    std::fs::write(path("a"), DATA)?;
    std::fs::write(path("b"), b"end")?;
    let mut coord = test_catalog().await;
    let (tx, _rx) = mpsc::channel(32);
    let added = coord
        .add_torrent(
            path("fixture.torrent").to_str().unwrap(),
            Some(dir.path().to_str().unwrap()),
            tx,
        )
        .await?;
    assert_eq!(added.pieces_have, meta.piece_count());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let stream = TcpStream::connect(listener.local_addr()?).await?;
    let (socket, addr) = listener.accept().await?;
    let peer = crate::swarm::inbound::IncomingPeer::new(
        PeerStream::Left(socket),
        addr,
        [7; 20],
        PeerProtocol::negotiated(Capabilities::BASE, matches!(protocol, 2 | 4)),
        Handshake::new(wire_hash, [8; 20]),
    );
    coord.active_swarms[&hash].admit(peer).await?;
    let mut wire = Framed::new(stream, PeerCodec::default());
    assert_eq!(wire.next().await.unwrap()?, PeerMessage::HaveAll);
    assert!(matches!(
        wire.next().await.unwrap()?,
        PeerMessage::Extended { ext_id: 0, .. }
    ));
    wire.send(PeerMessage::HaveNone).await?;
    wire.send(PeerMessage::Extended {
        ext_id: 0,
        payload: b"d1:md12:Tr_hashpiecei71eee".to_vec(),
    })
    .await?;
    for _ in 0..meta.piece_count() {
        assert!(matches!(
            wire.next().await.unwrap()?,
            PeerMessage::AllowedFast { .. }
        ));
    }
    for source in 0..4 {
        match source {
            1 => std::fs::write(path("a"), b"altered")?,
            2 => std::fs::rename(path("a"), path("absent"))?,
            3 => std::fs::write(path("a"), DATA)?,
            _ => {}
        }
        for (range, (begin, length)) in [(0, 3), (7, 2), (6, 2), (16383, 2)].into_iter().enumerate()
        {
            wire.send(PeerMessage::Request {
                index: 0,
                begin,
                length,
            })
            .await?;
            let message = wire.next().await.context("lost FAST peer")??;
            let (reply, merkle) = match (&meta.verification, message) {
                (
                    Verification::Merkle(tree),
                    PeerMessage::Extended {
                        ext_id: 71,
                        payload,
                    },
                ) => (tree.receive(&payload)?, true),
                (_, other) => (other, false),
            };
            let (sent, correct, rejected) = match reply {
                PeerMessage::Piece {
                    index: 0,
                    begin: offset,
                    data,
                } => {
                    let expected = match range {
                        0 => b"pay".as_slice(),
                        1 => &[0, 0],
                        2 => &[b'd', 0],
                        _ => &[],
                    };
                    (true, offset == begin && data == expected, false)
                }
                PeerMessage::RejectRequest {
                    index: 0,
                    begin: offset,
                    length: len,
                } => (false, false, begin == offset && len == length),
                other => bail!("unexpected upload {other:?}"),
            };
            events.push(json!({"action":"request","args":[protocol,source,range],"state":{"sent":sent,"merkle":merkle,"correct":correct,"rejected":rejected}}));
        }
    }
    coord.stop_torrent(&hash).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_upload() -> Result<()> {
    let mut events = vec![json!({"state":{"sent":false}})];
    for protocol in 0..5 {
        timeout(Duration::from_secs(4), probe(protocol, &mut events)).await??;
    }
    trace_model("bep_0003_upload", 3, events);
    Ok(())
}
