use super::*;
use crate::db::own::DownloadState;
use crate::{
    bep::{
        bep_0003::{bitfield::Bitfield, messages::PeerCodec},
        bep_0004::Capabilities,
        bep_0009::MetadataSource,
        bep_0010::{LocalExtensionMap, PeerExtensionMap},
        bep_0021::SeedStatus,
        bep_0027::Discovery,
        bep_0052::metainfo::TorrentVersion,
    },
    protocol::peer::{NegotiatedPeer, PeerCommand, PeerEvent},
    storage::layout::{TorrentFile, TorrentLayout},
    swarm::network::SwarmIdentity,
};
use futures::{SinkExt, StreamExt};
use tokio::{
    sync::mpsc,
    time::{Duration, timeout},
};
use tokio_util::codec::Framed;

fn offer(id: u8) -> PeerMessage {
    PeerMessage::Extended {
        ext_id: 0,
        payload: format!("d1:md12:Tr_hashpiecei{id}eee").into_bytes(),
    }
}

async fn upload(merkle: bool, fast: bool, remote: u8, first: bool) -> Result<serde_json::Value> {
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(file.path(), b"abcd")?;
    let topic = [0xab; 20];
    let version = if merkle {
        TorrentVersion::Merkle
    } else {
        TorrentVersion::V1Only
    };
    let layout = Arc::new(TorrentLayout::from_resolved(
        topic,
        4,
        version,
        vec![TorrentFile {
            file_index: 0,
            path: "a".into(),
            size: 4,
            disk_path: file.path().to_string_lossy().into_owned(),
            is_padding: false,
        }],
    ));
    let tree = MerkleTorrent::from_layout(&h(b"abcd"), 4, 4)?;
    let net = SwarmIdentity::new(topic, Discovery::TrackerOnly)
        .on(None)
        .with_merkle(merkle.then_some(tree.clone()));
    let net = if merkle {
        net.for_seed(None)?
    } else {
        net.for_v1_seed(vec![h(b"abcd")])?
    };
    let (local, stream) = tokio::io::duplex(4096);
    let (events, _rx) = mpsc::channel(32);
    let (commands, receiver) = mpsc::channel(8);
    let protocol = Capabilities::from([0, 0, 0, 0, 0, 16, 0, if fast { 4 } else { 0 }]).into();
    let peer = NegotiatedPeer::new(local, "127.0.0.1:5151".parse()?, [1; 20], protocol)
        .on(&net, None)
        .seeding(
            layout,
            Bitfield::complete(1),
            SeedStatus::Complete,
            MetadataSource::default(),
            events,
            receiver,
        );
    let mut wire = Framed::new(stream, PeerCodec::default());
    let task = tokio::spawn(peer.run());
    assert!(matches!(
        wire.next().await.unwrap()?,
        PeerMessage::HaveAll | PeerMessage::Bitfield { .. }
    ));
    let PeerMessage::Extended { ext_id: 0, payload } = wire.next().await.unwrap()? else {
        anyhow::bail!("no extension handshake")
    };
    let announced =
        PeerExtensionMap::new(tree.offer(LocalExtensionMap::default())).negotiated(&payload)?;
    assert_eq!(announced.supports::<HashPiece>(), merkle);
    wire.send(PeerMessage::Bitfield { bitfield: vec![0] })
        .await?;
    wire.send(offer(71)).await?;
    if remote != 1 {
        wire.send(offer(if remote == 0 { 0 } else { 91 })).await?;
    }
    commands.send(PeerCommand::Unchoke).await?;
    assert_eq!(wire.next().await.unwrap()?, PeerMessage::Unchoke);
    let offset = if first { 0 } else { 2 };
    wire.send(PeerMessage::Request {
        index: 0,
        begin: offset,
        length: 2,
    })
    .await?;
    let body = if first { b"ab" } else { b"cd" };
    let reply = wire.next().await.transpose()?;
    let (id, proof, delivered, rejected, closed) = match reply {
        Some(PeerMessage::Extended { ext_id, payload }) => {
            let path = if first {
                proof_bytes(&[(0, h(b"abcd"))])
            } else {
                b"le".to_vec()
            };
            let filled = payload.len() > 12 + 2 + body.len();
            (
                i32::from(ext_id),
                filled,
                payload == raw(0, offset, &path, body),
                false,
                false,
            )
        }
        Some(PeerMessage::Piece {
            index: 0,
            begin,
            data,
        }) => (0, false, begin == offset && data == body, false, false),
        Some(PeerMessage::RejectRequest {
            index: 0,
            begin,
            length: 2,
        }) => (-1, false, false, begin == offset, false),
        None => (-1, false, false, false, true),
        other => anyhow::bail!("unexpected upload response {other:?}"),
    };
    drop(wire);
    task.await??;
    Ok(
        json!({"action":"upload","args":[merkle,fast,remote,first],"state":{
            "merkle":announced.supports::<HashPiece>(),"wire_id":id,"proof":proof,"delivered":delivered,"rejected":rejected,"closed":closed
        }}),
    )
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0030_wire() -> Result<()> {
    let mut events = vec![json!({"state":{"wire_id":-1}})];
    for merkle in [false, true] {
        for fast in [false, true] {
            for remote in 0..3 {
                for first in [false, true] {
                    events.push(
                        timeout(Duration::from_secs(3), upload(merkle, fast, remote, first))
                            .await??,
                    );
                }
            }
        }
    }
    trace_model("bep_0030_wire", 30, events);
    Ok(())
}

#[tokio::test]
async fn accepts_only_negotiated_hashpieces_and_correlates_fast_requests() -> Result<()> {
    for scenario in 0..4 {
        timeout(Duration::from_secs(3),async {
            let root=reference(vec![h(b"a"),h(b"b"),h(b"c")]);
            let tree=MerkleTorrent::from_layout(&root,1,3)?;
            let net=SwarmIdentity::new([2;20],Discovery::Public).on(None).with_merkle(Some(tree.clone()));
            let (local,stream)=tokio::io::duplex(4096);
            let (events,mut rx)=mpsc::channel(32);
            let (commands,receiver)=mpsc::channel(8);
            let peer=NegotiatedPeer::new(local,"127.0.0.1:5151".parse()?,[1;20],Capabilities::BASE.into()).on(&net,None).leeching(3,events,receiver);
            let mut wire=Framed::new(stream,PeerCodec::default());
            let task=tokio::spawn(peer.run());
            assert_eq!(wire.next().await.unwrap()?,PeerMessage::HaveNone);
            let PeerMessage::Extended{ext_id:0,payload}=wire.next().await.unwrap()? else {anyhow::bail!("no extension handshake")};
            let offered=PeerExtensionMap::new(tree.offer(LocalExtensionMap::default())).negotiated(&payload)?;
            let PeerMessage::Extended{ext_id,..}=MerkleTorrent::from_layout(&h(b"c"),1,1)?.frame(&offered,0,0,vec![b'c'])? else {anyhow::bail!("missing Tr_hashpiece")};
            wire.send(PeerMessage::HaveAll).await?;
            if scenario!=3 {wire.send(offer(71)).await?;}
            wire.send(PeerMessage::Unchoke).await?;
            while !matches!(rx.recv().await.context("disconnected")?, PeerEvent::PeerUnchoked{..}) {}
            commands.send(PeerCommand::RequestBlock{index:2,begin:0,length:1}).await?;
            assert_eq!(wire.next().await.unwrap()?, PeerMessage::Request{index:2,begin:0,length:1});
            let response=match scenario {
                1=>PeerMessage::Piece{index:2,begin:0,data:vec![b'c']},
                _=>PeerMessage::Extended{ext_id,payload:envelope(2,if scenario==2 {3} else {0})},
            };
            wire.send(response).await?;
            let response=rx.recv().await;
            assert_eq!(matches!(response,Some(PeerEvent::BlockDownloaded{piece_index:2,offset:0,ref data,..}) if data==b"c"),scenario==0);
            assert_eq!(tree.verifies(2,b"c",1),scenario==0);
            drop(wire);
            task.await??;
            Ok::<_,anyhow::Error>(())
        }).await??;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0030_fetch() -> Result<()> {
    for corrupt in [false, true] {
        let events = timeout(Duration::from_secs(8), fetch(corrupt)).await??;
        trace_model("bep_0030_fetch", 30, events);
    }
    Ok(())
}

async fn fetch(corrupt: bool) -> Result<Vec<serde_json::Value>> {
    use crate::{
        bep::bep_0003::handshake::Handshake, db::own::OwnDb, swarm::downloads::Downloads,
        tracker::TrackerClient,
    };
    use tokio::net::TcpListener;
    let root = reference(vec![h(b"a"), h(b"b"), h(b"c")]);
    let mut info = b"d5:filesl".to_vec();
    for name in ["a", "b", "c"] {
        info.extend(format!("d6:lengthi1e4:pathl1:{name}ee").bytes());
    }
    info.extend(b"e4:name3:set12:piece lengthi1e9:root hash20:");
    info.extend(root);
    info.push(b'e');
    let topic = h(&info);
    let db = OwnDb::connect_in_memory().await?;
    db.upsert_torrent(
        &topic,
        "set",
        1,
        3,
        &[],
        &[1; 20],
        6881,
        Some(&info),
        None,
        TorrentVersion::Merkle,
    )
    .await?;
    let mut coordinator = Downloads::new(
        db.clone(),
        Arc::new(TrackerClient::new()),
        Default::default(),
        [1; 20],
        std::num::NonZeroU16::new(6881),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&x.pe={}&so=2",
        hex::encode(topic),
        listener.local_addr()?
    );
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("2-c");
    let mut events = vec![
        json!({"state":{"published":path.exists(),"serving":db.get_have_piece_indices(&topic).await?}}),
    ];
    let ids = coordinator
        .sources()
        .select(&magnet)
        .await?
        .start(&mut coordinator, dir.path())
        .await?;
    assert_eq!(ids.len(), 1);
    let mut stream = listener.accept().await?.0;
    let offered = Handshake::read(&mut stream).await?;
    let reply = Handshake::new(topic, [8; 20]);
    reply.accept(&offered, None)?;
    reply.write(&mut stream).await?;
    let mut wire = Framed::new(stream, PeerCodec::default());
    wire.send(PeerMessage::HaveAll).await?;
    wire.send(PeerMessage::Unchoke).await?;
    let mut attempts = 0;
    let mut code = None;
    while let Some(message) = wire.next().await {
        match message? {
            PeerMessage::Extended { ext_id: 0, payload } => {
                let tree = MerkleTorrent::from_layout(&h(b"a"), 1, 1)?;
                let map = PeerExtensionMap::new(tree.offer(LocalExtensionMap::default()))
                    .negotiated(&payload)?;
                let PeerMessage::Extended { ext_id, .. } = tree.frame(&map, 0, 0, vec![b'a'])?
                else {
                    anyhow::bail!("missing Merkle offer")
                };
                code = Some(ext_id);
                wire.send(offer(91)).await?;
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                assert_eq!((begin, length), (0, 1));
                attempts += 1;
                let cached = MerkleTorrent::from_layout(&root, 1, 3)?;
                db.load_merkle_proofs(&topic, &cached).await?;
                events.push(json!({"action":if attempts==1 {"select"} else {"retry"},"args":[],"state":{
                    "attempts":attempts,"requested":index,"published":path.exists(),
                    "serving":db.get_have_piece_indices(&topic).await?,"retained":cached.knows(index)
                }}));
                let wrong = corrupt && attempts == 1;
                wire.send(PeerMessage::Extended {
                    ext_id: code.context("request before Tr_hashpiece negotiation")?,
                    payload: envelope(index, u8::from(wrong)),
                })
                .await?;
                if !wrong {
                    break;
                }
            }
            _ => {}
        }
    }
    loop {
        let row = db
            .get_active_downloads()
            .await?
            .pop()
            .context("download lost")?;
        if row.state == DownloadState::Complete {
            break;
        }
        ensure!(row.state != DownloadState::Failed, "download failed");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let cached = MerkleTorrent::from_layout(&root, 1, 3)?;
    db.load_merkle_proofs(&topic, &cached).await?;
    events.push(json!({"action":"finish","args":[],"state":{
        "attempts":attempts,
        "published":std::fs::read(&path).is_ok_and(|data|data==b"c"),
        "retained":cached.verifies(2,b"c",1)&&cached.proof(2).is_ok(),
        "serving":db.get_have_piece_indices(&topic).await?
    }}));
    Ok(events)
}
