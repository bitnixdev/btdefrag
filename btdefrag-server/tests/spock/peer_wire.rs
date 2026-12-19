//! Drive a live peer over Tokio's duplex transport, including the actual
//! serializer, request accounting, cancellation, dispatch and disconnect paths.
use anyhow::{Context, Result, ensure};
use btdefrag_server::{
    bep::{
        bep_0003::{
            handshake::Handshake,
            messages::{PeerCodec, PeerMessage as Frame},
        },
        bep_0004::Capabilities,
        bep_0052::metainfo::TorrentVersion,
    },
    protocol::peer::{PeerCommand as Command, PeerConnection, PeerEvent as Event},
    swarm::network::SwarmIdentity,
};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{io::duplex, sync::mpsc, time::timeout};
use tokio_util::codec::Framed;

#[derive(Default, serde::Serialize)]
struct Outcome {
    closed: bool,
    rejected: bool,
    delivered: bool,
    suggestion: bool,
    report: bool,
}

pub async fn observe(message: &Value) -> Result<Value> {
    if message["op"] == "reset" {
        return Ok(json!(Outcome::default()));
    }
    ensure!(
        message["action"] == "Session::exchange",
        "unexpected action {message}"
    );
    let (route, fast, scenario): (u8, bool, u8) = serde_json::from_value(message["args"].clone())?;
    let outcome = timeout(Duration::from_secs(3), exchange(route, fast, scenario)).await??;
    Ok(json!(outcome))
}

async fn exchange(route: u8, fast: bool, scenario: u8) -> Result<Outcome> {
    let version = match route {
        0 => TorrentVersion::V1Only,
        1 => TorrentVersion::V2Only,
        _ => TorrentVersion::Hybrid,
    };
    let network = SwarmIdentity::from_info([1; 20], version, Some(b"de"))?.on(None);
    let hash = network
        .wire_hashes()
        .nth(usize::from(route >= 3))
        .context("missing swarm")?;
    let flags = Capabilities::from([0, 0, 0, 0, 0, 0, 0, if fast { 4 } else { 0 }]);
    let reply = Handshake::new(hash, [2; 20]).advertising(flags);
    let (remote, negotiated) = if route == 4 {
        let (_, id, caps) = network.answer(&reply, [3; 20])?;
        (id, caps)
    } else {
        network.accept(&network.offer([3; 20]), &reply)?
    };
    let (local, other) = duplex(4096);
    let (commands, queue) = mpsc::channel(8);
    let (events, mut reports) = mpsc::channel(32);
    let connection = PeerConnection::new_leeching(
        remote,
        "127.0.0.1:6881".parse()?,
        local,
        events,
        queue,
        negotiated,
        &network,
        None,
        1,
    );
    let task = tokio::spawn(connection.run());
    let mut wire = Framed::new(other, PeerCodec::default());
    let mut outcome = Outcome::default();
    wire.send(Frame::Bitfield {
        bitfield: vec![0x80],
    })
    .await?;
    if matches!(scenario, 0 | 4) {
        commands
            .send(Command::RequestBlock {
                index: 0,
                begin: 0,
                length: 8,
            })
            .await?;
        commands
            .send(Command::CancelBlock {
                index: 0,
                begin: 0,
                length: 8,
            })
            .await?;
    }
    commands.send(Command::SendInterested).await?;
    // A frame after the request and cancel gives a deterministic barrier.
    loop {
        match wire.next().await.context("closed before request")?? {
            Frame::Interested => break,
            Frame::HaveNone => outcome.report = true,
            Frame::Request { .. } | Frame::Cancel { .. } => (),
            frame => anyhow::bail!("unexpected {frame:?}"),
        }
    }
    wire.send(Frame::Choke).await?;
    wire.send(match scenario {
        0 => Frame::RejectRequest {
            index: 0,
            begin: 0,
            length: 8,
        },
        1 | 4 => Frame::Piece {
            index: 0,
            begin: 0,
            data: vec![6; 8],
        },
        2 => Frame::SuggestPiece { piece_index: 0 },
        3 => Frame::Request {
            index: 0,
            begin: 0,
            length: 8,
        },
        _ => anyhow::bail!("unknown scenario"),
    })
    .await?;
    wire.send(Frame::Interested).await?;
    loop {
        match reports.recv().await.context("missing peer event")? {
            Event::Disconnected { .. } => {
                outcome.closed = true;
                break;
            }
            Event::Interested { .. } => {
                commands.send(Command::Shutdown).await?;
                break;
            }
            Event::BlockDownloaded {
                piece_index,
                offset,
                data,
                ..
            } => {
                assert_eq!((piece_index, offset, data), (0, 0, vec![6; 8]));
                outcome.delivered = true;
            }
            Event::RequestRejected {
                index,
                begin,
                length,
                ..
            } => {
                assert_eq!((index, begin, length), (0, 0, 8));
                outcome.rejected = true;
            }
            Event::SuggestPiece { .. } => outcome.suggestion = true,
            Event::Connected { .. } | Event::PeerChoked { .. } | Event::PeerBitfield { .. } => (),
            event => anyhow::bail!("unexpected {event:?}"),
        }
    }
    while let Some(frame) = wire.next().await {
        ensure!(
            matches!(
                frame?,
                Frame::RejectRequest {
                    index: 0,
                    begin: 0,
                    length: 8
                }
            ),
            "unexpected reply"
        );
        assert!(!outcome.rejected, "duplicate rejection");
        outcome.rejected = true;
    }
    task.await??;
    Ok(outcome)
}
