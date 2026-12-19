use super::*;
use crate::{
    bep::{
        bep_0003::messages::{PeerCodec, PeerMessage},
        bep_0004::Capabilities,
        bep_0010::PeerExtensionMap,
        bep_0027::Discovery,
        bep_0029::UtpPort,
        conformance::trace,
    },
    protocol::peer::{PeerCommand, PeerConnection},
    swarm::{inbound::SwarmRoutes, network::SwarmIdentity},
};
use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use serde_json::json;
use tokio::{io::duplex, sync::mpsc};
use tokio_util::{codec::Framed, sync::CancellationToken};

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_offer() -> Result<()> {
    let mut run =
        vec![json!({"state":{"offered":PeerExtensionMap::default().advertises_holepunch()}})];
    for public in [false, true] {
        for utp in [false, true] {
            let cancel = CancellationToken::new();
            let (listener, _) =
                UtpPort::bind(utp.then_some("127.0.0.1:0".parse()?), None, cancel.clone()).await?;
            let routes = SwarmRoutes::new(None).with_utp(listener.as_ref());
            let identity = SwarmIdentity::new(
                [7; 20],
                if public {
                    Discovery::Public
                } else {
                    Discovery::TrackerOnly
                },
            );
            let network = routes.network(identity);
            let (stream, remote) = duplex(8192);
            let (tx, mut events) = mpsc::channel(8);
            let (commands, rx) = mpsc::channel(8);
            let peer = PeerConnection::new_leeching(
                [5; 20],
                "127.0.0.1:6881".parse()?,
                stream,
                tx,
                rx,
                Capabilities::BASE.into(),
                &network,
                Some(6881),
                1,
            );
            let task = tokio::spawn(peer.run());
            let mut wire = Framed::new(remote, PeerCodec::default());
            assert_eq!(
                wire.next().await.context("expected inventory")??,
                PeerMessage::HaveNone
            );
            let PeerMessage::Extended { ext_id: 0, payload } =
                wire.next().await.context("expected offer")??
            else {
                anyhow::bail!("missing offer")
            };
            let offered = PeerExtensionMap::default()
                .negotiated(&payload)?
                .advertises_holepunch();
            run.push(json!({"action":"join","args":[public,utp],"state":{"offered":offered}}));
            assert!(matches!(
                events.recv().await,
                Some(PeerEvent::Connected { .. })
            ));
            wire.send(PeerMessage::HaveNone).await?;
            assert!(matches!(
                events.recv().await,
                Some(PeerEvent::PeerHaveNone { .. })
            ));
            let address = "11.22.33.44:5000".parse()?;
            for remote_id in [0, 77, 0, 93] {
                let update = format!("d1:md12:ut_holepunchi{remote_id}eee");
                wire.send(PeerMessage::Extended {
                    ext_id: 0,
                    payload: update.into_bytes(),
                })
                .await?;
                assert!(matches!(
                    events.recv().await,
                    Some(PeerEvent::ExtensionHandshake { .. })
                ));
                for id in [99, UT_HOLEPUNCH_ID] {
                    wire.feed(PeerMessage::Extended {
                        ext_id: id,
                        payload: Holepunch::Rendezvous(address).encode(),
                    })
                    .await?;
                }
                // A second handshake marks the end of this receive batch.
                wire.send(PeerMessage::Extended {
                    ext_id: 0,
                    payload: b"de".to_vec(),
                })
                .await?;
                let next = events.recv().await;
                let received = matches!(next,Some(PeerEvent::Holepunch{message:Holepunch::Rendezvous(target),..}) if target==address);
                if received {
                    assert!(matches!(
                        events.recv().await,
                        Some(PeerEvent::ExtensionHandshake { .. })
                    ))
                } else {
                    assert!(matches!(next, Some(PeerEvent::ExtensionHandshake { .. })))
                }
                run.push(json!({"action":"negotiate","args":[remote_id!=0],"state":{"enabled":received}}));
                if received {
                    commands
                        .send(PeerCommand::SendHolepunch(Holepunch::Connect(address)))
                        .await?;
                    let reply = wire.next().await.context("missing reply")??;
                    assert_eq!(
                        reply,
                        PeerMessage::Extended {
                            ext_id: remote_id,
                            payload: Holepunch::Connect(address).encode()
                        }
                    );
                }
            }
            commands.send(PeerCommand::Shutdown).await?;
            task.await??;
            cancel.cancel();
        }
    }
    trace(55, run);
    Ok(())
}
use crate::protocol::peer::PeerEvent;

#[test]
fn exact_lengths_addresses_and_network_byte_order() {
    for (endpoint, wire) in [
        ("12.34.56.78:4660", vec![0, 0, 12, 34, 56, 78, 0x12, 0x34]),
        (
            "[2001:db8::1]:4660",
            vec![
                0, 1, 32, 1, 13, 184, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x12, 0x34,
            ],
        ),
    ] {
        let addr = endpoint.parse().unwrap();
        for (kind, code, expected) in [
            (0, 0, Holepunch::Rendezvous(addr)),
            (1, 0, Holepunch::Connect(addr)),
            (2, 1, Holepunch::Error(addr, Failure::NoSuchPeer)),
            (2, 2, Holepunch::Error(addr, Failure::NotConnected)),
            (2, 3, Holepunch::Error(addr, Failure::NoSupport)),
            (2, 4, Holepunch::Error(addr, Failure::NoSelf)),
        ] {
            let mut bytes = wire.clone();
            bytes[0] = kind;
            bytes.extend([0, 0, 0, code]);
            assert_eq!(expected.encode(), bytes);
            for size in 0..=bytes.len() {
                let valid = bytes.len() == size || (kind < 2 && size == wire.len());
                assert_eq!(Holepunch::decode(&bytes[..size]), valid.then_some(expected));
            }
            bytes.push(0);
            assert_eq!(Holepunch::decode(&bytes), None);
            bytes.pop();
            *bytes.last_mut().unwrap() = 5;
            assert_eq!(Holepunch::decode(&bytes), None);
            bytes[1] = 2;
            assert_eq!(Holepunch::decode(&bytes), None);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn public_only_and_limited_attempts() {
    for target in [
        "127.0.0.1:6881",
        "10.0.0.1:443",
        "169.254.169.254:80",
        "192.168.1.1:53",
        "224.5.6.7:9000",
        "9.9.9.9:0",
        "[::1]:1",
        "[::ffff:127.0.0.1]:80",
        "[fc00::1]:1",
        "[fe80::1]:53",
        "[2001:db8::1]:5000",
    ] {
        assert!(Destination::try_from(target.parse::<SocketAddr>().unwrap()).is_err());
    }
    let mut budget = Window::default();
    let addr = |n| SocketAddr::from(([16, 1, 2, n], 4400));
    for i in 0..8 {
        assert!(budget.reserve([i / 2; 20], addr(i)));
        assert!(!budget.reserve([14; 20], addr(i)));
        if i % 2 == 1 {
            assert!(!budget.reserve([i / 2; 20], addr(99)));
        }
    }
    assert!(!budget.reserve([14; 20], addr(99)));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(budget.reserve([14; 20], addr(0)));
}
