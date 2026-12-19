//! Hold one real dial pending across an HTTP tracker refresh. The two
//! loopback routes allow a private tracker change and a permanent refusal.
use super::{tests::test_swarm, *};
use crate::{
    bep::{bep_0003::handshake::Handshake, bep_0027::Discovery, conformance},
    swarm::network::SwarmIdentity,
    tracker::AnnounceEvent,
};
use anyhow::Result;
use axum::{Router, extract::Path, routing::get};
use futures::StreamExt;
use serde_json::{Value, json};
use std::sync::Mutex;
use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

#[derive(Clone, Copy)]
struct Refresh {
    restricted: bool,
    failover: bool,
    referral: &'static str,
    matches: bool,
}

impl Refresh {
    fn reply(self, tier: u8, first: bool, port: u16) -> Vec<u8> {
        if self.failover && tier == 0 && !first {
            return b"d14:failure reason4:busy8:retry in5:nevere".to_vec();
        }
        if first || self.referral == "Compact" {
            return [
                b"d8:intervali30e5:peers6:\x7f\0\0\x01".as_slice(),
                &port.to_be_bytes(),
                b"e",
            ]
            .concat();
        }
        let ip = if self.referral == "Native" {
            "127.0.0.1"
        } else {
            "::ffff:127.0.0.1"
        };
        format!(
            "d8:intervali30e5:peersld2:ip{}:{ip}7:peer id20:abcdefghijklmnopqrst4:porti{port}eeee",
            ip.len()
        )
        .into_bytes()
    }

    async fn exchange(self) -> Result<Vec<Value>> {
        let (mut swarm, _reports, _commands) = test_swarm().await;
        let hash = swarm.info_hash;
        let peer = TcpListener::bind("127.0.0.1:0").await?;
        let port = peer.local_addr()?.port();
        let tracker = TcpListener::bind("127.0.0.1:0").await?;
        let address = tracker.local_addr()?;
        let calls = Arc::new(Mutex::new(Vec::<u8>::new()));
        let wire = calls.clone();
        let routes = Router::new().route(
            "/{tier}",
            get(move |Path(tier): Path<u8>| {
                let mut log = wire.lock().unwrap();
                let first = log.is_empty();
                log.push(tier);
                async move { self.reply(tier, first, port) }
            }),
        );
        let stop = CancellationToken::new();
        let done = stop.clone();
        let server = tokio::spawn(async move {
            axum::serve(tracker, routes)
                .with_graceful_shutdown(done.cancelled_owned())
                .await
        });
        let disposition = if self.restricted {
            Discovery::TrackerOnly
        } else {
            Discovery::Public
        };
        swarm.network = SwarmIdentity::new(hash, disposition).on(None);
        let tiers = vec![
            vec![format!("http://{address}/0")],
            vec![format!("http://{address}/1")],
        ];
        swarm.trackers = TrackerSession::new(
            Arc::new(TrackerClient::new()),
            AnnounceList::from_tiers_unshuffled(tiers),
            swarm.network.join_trackers(),
            hash,
            swarm.peer_id,
            6881,
            1,
        );
        let mut sent = 0;
        let mut observe = |swarm: &LeechingSwarm| {
            let log = calls.lock().unwrap();
            let state = json!({"contacts":swarm.known_peers.len(),"calls":log[sent..],"pending":!swarm.connections.is_empty(),"admitted":!swarm.peers.is_empty()});
            sent = log.len();
            state
        };
        let mut trace = vec![json!({"state":observe(&swarm)})];
        Self::announce(&mut swarm, AnnounceEvent::Started).await;
        swarm.connect_to_new_peers().await;
        let (mut socket, _) = peer.accept().await?;
        let offer = Handshake::read(&mut socket).await?;
        trace.push(json!({"action":"dial","args":[self.restricted],"state":observe(&swarm)}));
        Self::announce(&mut swarm, AnnounceEvent::None).await;
        trace.push(json!({"action":"refresh","args":[self.failover,self.referral],"state":observe(&swarm)}));
        if swarm.connections.is_empty() {
            // The previous private tracker can no longer attach this socket.
            assert_eq!(socket.read(&mut [0; 1]).await?, 0);
        } else {
            let id = if self.matches {
                *b"abcdefghijklmnopqrst"
            } else {
                [0x79; 20]
            };
            let reply = Handshake::new(hash, id);
            reply.accept(&offer, None)?;
            reply.write(&mut socket).await?;
            let (_, dial) = swarm.connections.join_next().await.unwrap()?;
            swarm.connected_addrs.remove(&peer.local_addr()?);
            if let Ok(peer) = dial {
                swarm.handle_peer(peer, Direction::Outbound).await;
            }
        }
        trace.push(json!({"action":"answer","args":[self.matches],"state":observe(&swarm)}));
        Self::announce(&mut swarm, AnnounceEvent::None).await;
        trace.push(json!({"action":"repeat","args":[],"state":observe(&swarm)}));
        stop.cancel();
        server.await??;
        Ok(trace)
    }

    async fn announce(swarm: &mut LeechingSwarm, event: AnnounceEvent) {
        let notices = swarm
            .trackers
            .announce(event, 0, 0)
            .collect::<Vec<_>>()
            .await;
        for notice in notices {
            swarm.handle_announcement(notice).await;
        }
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0023_refresh() -> Result<()> {
    for referral in ["Native", "Mapped", "Compact"] {
        for restricted in [false, true] {
            for failover in [false, true] {
                for matches in [false, true] {
                    let case = Refresh {
                        restricted,
                        failover,
                        referral,
                        matches,
                    };
                    let trace = timeout(Duration::from_secs(5), case.exchange()).await??;
                    conformance::trace_model("bep_0023_refresh", 23, trace);
                }
            }
        }
    }
    Ok(())
}
