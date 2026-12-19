//! A real peer receives a super-seed's offers, then requests a block.
//! Include the frames that arrive before and after another peer's HAVE.
use anyhow::{Context, Result, bail, ensure};
use btdefrag_server::{
    bep::{
        bep_0003::{
            bitfield::Bitfield,
            messages::{PeerCodec, PeerMessage as Frame},
        },
        bep_0004::Capabilities,
        bep_0006::AllowedFastSet,
        bep_0016::SuperSeed,
        bep_0021::SeedStatus,
        bep_0027::Discovery,
        bep_0052::metainfo::TorrentVersion,
    },
    protocol::peer::{NegotiatedPeer, PeerCommand, PeerEvent},
    storage::layout::{TorrentFile, TorrentLayout},
    swarm::network::SwarmIdentity,
};
use futures::{FutureExt, SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{io::duplex, sync::mpsc, time::timeout};
use tokio_util::codec::Framed;

pub async fn observe(message: &Value) -> Result<Value> {
    if message["op"] == "reset" {
        return Ok(json!({"last":-1,"wire":[],"closed":false}));
    }
    ensure!(
        message["action"] == "Exchange::rebalance",
        "unexpected action {message}"
    );
    let (fast, extension, published, stale, coalesced) =
        serde_json::from_value(message["args"].clone())?;
    timeout(
        Duration::from_secs(3),
        exchange(fast, extension, published, stale, coalesced),
    )
    .await?
}

async fn exchange(
    fast: bool,
    extension: bool,
    published: bool,
    stale: bool,
    coalesced: bool,
) -> Result<Value> {
    let a = [1; 20];
    let b = [2; 20];
    let bits = Bitfield::complete(4);
    let mut seed = SuperSeed::activate(true, 4, &bits).context("expected complete seed")?;
    let offers = seed.join(a);
    let _other = seed.join(b);
    if !published {
        seed.have(b, 0);
        if coalesced {
            seed.have(a, 2);
        }
    }
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(file.path(), b"abcd")?;
    let layout = TorrentLayout::from_resolved(
        a,
        1,
        TorrentVersion::V1Only,
        vec![TorrentFile {
            file_index: 0,
            path: "file".to_owned(),
            size: 4,
            disk_path: file.path().to_string_lossy().into_owned(),
            is_padding: false,
        }],
    );
    use sha1::{Digest, Sha1};
    let hashes = b"abcd"
        .iter()
        .map(|byte| Sha1::digest([*byte]).into())
        .collect();
    let network = SwarmIdentity::new(a, Discovery::Public)
        .on(None)
        .for_v1_seed(hashes)?;
    let (local, remote) = duplex(4096);
    let (events, mut reports) = mpsc::channel(32);
    let (commands, queue) = mpsc::channel(8);
    let flags = Capabilities::from([
        0,
        0,
        0,
        0,
        0,
        if extension { 16 } else { 0 },
        0,
        if fast { 4 } else { 0 },
    ]);
    let peer = NegotiatedPeer::new(local, "127.0.0.1:6881".parse()?, a, flags.into())
        .on(&network, None)
        .seeding(
            Arc::new(layout),
            bits,
            SeedStatus::Complete,
            Default::default(),
            events,
            queue,
        )
        .distributing(offers, AllowedFastSet::default());
    let mut run = Box::pin(peer.run());
    let mut wire = Framed::new(remote, PeerCodec::default());
    wire.send(Frame::Bitfield { bitfield: vec![0] }).await?;
    if extension {
        wire.send(Frame::Extended {
            ext_id: 0,
            payload: b"d1:md11:lt_donthavei73eee".to_vec(),
        })
        .await?;
    }
    commands.send(PeerCommand::Unchoke).await?;
    let mut frames = Vec::new();
    let mut last = -1;
    // Drive the actor to quiescence on this runtime before the next action.
    for stage in 0..3 {
        if stage == 1 && published {
            seed.have(b, 0);
            if coalesced {
                seed.have(a, 2);
            }
        }
        let new_piece = if coalesced { 3 } else { 2 };
        let index = if stale { 0 } else { new_piece };
        if stage == 2 {
            wire.send(Frame::Request {
                index,
                begin: 0,
                length: 1,
            })
            .await?;
        }
        wire.send(Frame::Interested).await?;
        let closed = tokio::select! {
            biased;
            result=&mut run=>{result?;true}
            _=async {while !matches!(reports.recv().await,Some(PeerEvent::Interested{..})|None){}}=>false
        };
        while let Some(Some(frame)) = wire.next().now_or_never() {
            match frame? {
                Frame::HaveNone
                | Frame::Bitfield { .. }
                | Frame::Extended { ext_id: 0, .. }
                | Frame::Unchoke
                    if stage == 0 => {}
                Frame::Have { piece_index } => {
                    assert!(
                        piece_index == 0 || piece_index == new_piece,
                        "piece 1 belongs to the other recipient"
                    );
                    last = piece_index as i32;
                    frames.push(if piece_index == 0 { 0 } else { 2 })
                }
                Frame::Extended {
                    ext_id: 73,
                    payload,
                } if payload == [0; 4] => frames.push(3),
                Frame::RejectRequest {
                    index: i,
                    begin: 0,
                    length: 1,
                } if i == index => frames.push(4),
                Frame::Piece {
                    index: piece,
                    begin: 0,
                    data,
                } if index == piece && piece == new_piece && data == [b'a' + piece as u8] => {
                    frames.push(5)
                }
                other => bail!("unexpected response {other:?}"),
            }
        }
        if closed {
            return Ok(json!({"last":last,"wire":frames,"closed":true}));
        }
    }
    Ok(json!({"last":last,"wire":frames,"closed":false}))
}
