//! The tracker gives the same proxy two names distinguished by destination
//! port. Look for duplicate SOCKS connections and misattributed IP identity.
use super::*;
use crate::bep::bep_0003::handshake::Handshake;
use crate::bep::bep_0012::AnnounceList;
use crate::bep::bep_0023::TrackerPeers;
use crate::bep::bep_0027::Discovery;
use crate::bep::bep_0037::tests::Tunnel;
use crate::swarm::{inbound::SwarmRoutes, network::SwarmIdentity};
use crate::tracker::AnnounceResponse;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};

struct ProxySwarm {
    listener: TcpListener,
    swarm: LeechingSwarm,
    sockets: Vec<TcpStream>,
}

impl ProxySwarm {
    async fn open() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = listener
            .local_addr()?
            .to_string()
            .parse()
            .map_err(anyhow::Error::msg)?;
        let (mut swarm, _, _) = tests::test_swarm().await;
        swarm.network = SwarmRoutes::anonymous(proxy)
            .network(SwarmIdentity::new(swarm.info_hash, Discovery::TrackerOnly));
        swarm.trackers = TrackerSession::new(
            Arc::new(TrackerClient::anonymous(proxy)?),
            AnnounceList::from_tiers_unshuffled(vec![]),
            swarm.network.join_trackers(),
            swarm.info_hash,
            swarm.peer_id,
            std::num::NonZeroU16::new(0),
            1,
        );
        Ok(Self {
            listener,
            swarm,
            sockets: Vec::new(),
        })
    }

    fn observe(&self) -> Value {
        json!({"pending":self.swarm.connections.len(),"admitted":self.swarm.peers.len(),"literal":self.swarm.busy_endpoints().len()})
    }

    async fn announce(&mut self, changed: bool) -> Result<Value> {
        let first = if changed { 'C' } else { 'A' }.to_string().repeat(20);
        let peers=serde_bencode::from_bytes(format!("ld2:ip9:localhost7:peer id20:{first}4:porti7011eed2:ip9:localhost7:peer id20:BBBBBBBBBBBBBBBBBBBB4:porti7012eee").as_bytes())?;
        let (peers, identities) = TrackerPeers::try_from((Some(peers), None))?.unresolved();
        self.swarm
            .handle_announcement(Announcement::Response {
                tier: 0,
                response: AnnounceResponse {
                    population: None,
                    interval: std::num::NonZeroU32::new(60),
                    peers,
                    identities,
                    warning_message: None,
                    tracker_id: None,
                    external_ip: None,
                },
            })
            .await;
        self.swarm.connect_to_new_peers().await;
        Ok(json!({"action":"announce","args":[changed],"state":self.observe()}))
    }

    async fn finish(&mut self) -> Result<Value> {
        let total = self.swarm.connections.len();
        for _ in 0..total {
            let (mut socket, port) = Tunnel::accept(&self.listener, true).await?.named()?;
            let id = match port {
                7011 => b'A',
                7012 => b'B',
                _ => anyhow::bail!("wrong target"),
            };
            ensure!(
                Handshake::read(&mut socket)
                    .await?
                    .identifies(&self.swarm.info_hash)
            );
            Handshake::new(self.swarm.info_hash, [id; 20])
                .write(&mut socket)
                .await?;
            self.sockets.push(socket);
            let (target, result) = self
                .swarm
                .connections
                .join_next()
                .await
                .context("missing pending dial")??;
            self.swarm.finish_dial(target, result).await;
        }
        Ok(json!({"action":"finish","args":[],"state":self.observe()}))
    }

    async fn scenario(mut self, changed: bool) -> Result<Vec<Value>> {
        let mut run = vec![json!({"state":self.observe()})];
        run.push(self.announce(false).await?);
        if !changed {
            // The tracker can correct a temporary replacement before the dial returns.
            run.push(self.announce(true).await?);
        }
        run.push(self.announce(changed).await?);
        run.push(self.finish().await?);
        if !changed {
            run.push(self.announce(false).await?);
            self.swarm
                .handle_peer_event(PeerEvent::Disconnected {
                    peer_id: [b'A'; 20],
                })
                .await;
            run.push(json!({"action":"release","args":[],"state":self.observe()}));
            run.push(self.announce(false).await?);
            tokio::time::pause();
            tokio::time::advance(CONNECT_INTERVAL).await;
            tokio::time::resume();
            run.push(json!({"action":"cooled","args":[],"state":self.observe()}));
            run.push(self.announce(false).await?);
            run.push(self.finish().await?);
        }
        self.swarm
            .handle_announcement(Announcement::TrackerChanged)
            .await;
        run.push(json!({"action":"switch","args":[],"state":self.observe()}));
        run.push(self.announce(false).await?);
        self.swarm
            .handle_announcement(Announcement::TrackerChanged)
            .await;
        run.push(json!({"action":"switch","args":[],"state":self.observe()}));
        Ok(run)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0037_targets() -> Result<()> {
    for changed in [false, true] {
        let run = tokio::time::timeout(
            CONNECT_INTERVAL + Duration::from_secs(8),
            ProxySwarm::open().await?.scenario(changed),
        )
        .await??;
        crate::bep::conformance::trace_model("bep_0037_targets", 37, run);
    }
    Ok(())
}
