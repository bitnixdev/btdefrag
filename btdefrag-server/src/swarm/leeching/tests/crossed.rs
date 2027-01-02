//! Two successful uTP handshakes compete for a single peer ID. A tracker
//! refresh can reach the swarm before the tie or before replacement admission.
use super::*;
use crate::{
    bep::{
        bep_0003::handshake::Handshake, bep_0004::Capabilities, bep_0023::TrackerPeers,
        bep_0029::UtpPort, conformance,
    },
    swarm::{
        inbound::SwarmRoutes, network::SwarmIdentity, rendezvous::Rendezvous, transport::PeerStream,
    },
    tracker::AnnounceResponse,
};
use anyhow::Result;
use serde_bencode::value::Value;
use serde_json::json;

async fn refresh(swarm: &mut LeechingSwarm, id: Option<[u8; 20]>) -> Result<()> {
    let payload = match id {
        None => Value::Bytes(vec![127, 0, 0, 1, 0x1a, 0xe1]),
        Some(id) => Value::List(vec![Value::Dict(HashMap::from([
            (b"ip".to_vec(), Value::Bytes(b"127.0.0.1".to_vec())),
            (b"port".to_vec(), Value::Int(6881)),
            (b"peer id".to_vec(), Value::Bytes(id.to_vec())),
        ]))]),
    };
    let (peers, identities) = TrackerPeers::try_from((Some(payload), None))?.unresolved();
    swarm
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
    Ok(())
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0055_identity() -> Result<()> {
    let addr: SocketAddr = "127.0.0.1:6881".parse()?;
    for outbound in [true, false] {
        for report in [2, 1, 0] {
            for matches in [true, false] {
                let (mut swarm, _events, _commands) = test_swarm().await;
                // The local fixture ID begins with 0xbb. In either direction,
                // the arriving connection is the one initiated by the lower ID.
                let (id, first, second) = if outbound {
                    ([0xcc; 20], Direction::Inbound, Direction::Outbound)
                } else {
                    ([0xaa; 20], Direction::Outbound, Direction::Inbound)
                };
                let (port, stream) = UtpPort::in_memory("127.0.0.1:6882".parse()?);
                swarm.network = SwarmRoutes::new(None)
                    .with_utp(Some(&port))
                    .network(SwarmIdentity::new(swarm.info_hash, Discovery::Public));
                swarm.rendezvous =
                    Rendezvous::new(swarm.peer_id, &swarm.network, Default::default());
                let mut incumbent = add_unchoked_peer(&mut swarm, id);
                swarm.pex_state.connected(id, addr, first);
                swarm.pex_state.observed_utp(id);
                refresh(&mut swarm, None).await?;
                let dial = swarm.known_peers.target(addr);
                let mut trace = vec![
                    json!({"state":{"incumbent":!incumbent.is_closed(),"current":dial.verify(id).is_ok()}}),
                ];
                let incoming = IncomingPeer::new(
                    PeerStream::Right(stream),
                    addr,
                    id,
                    Capabilities::BASE.into(),
                    Handshake::new(swarm.info_hash, id),
                );
                if report != 0 {
                    refresh(&mut swarm, Some(if report == 1 { id } else { [0x13; 20] })).await?;
                }
                if outbound {
                    swarm
                        .finish_dial(PeerTarget::Socket(dial), Ok(incoming))
                        .await;
                } else {
                    swarm.handle_peer(incoming, second).await;
                }
                let shutdown = matches!(incumbent.try_recv(), Ok(PeerCommand::Shutdown));
                // Waiting for the incumbent's disconnect is a single operation.
                // A second shutdown can race the new stream's admission.
                assert!(matches!(
                    incumbent.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ));
                trace.push(json!({"action":"offer","args":[outbound,report],"state":{
                    "incumbent":!incumbent.is_closed(),"shutdown":shutdown,
                    "current":swarm.known_peers.target(addr).verify(id).is_ok(),
                }}));
                refresh(&mut swarm, Some(if matches { id } else { [0x13; 20] })).await?;
                swarm
                    .handle_peer_event(PeerEvent::Disconnected { peer_id: id })
                    .await;
                trace.push(json!({"action":"release","args":[matches],"state":{
                    "incumbent":!incumbent.is_closed(),"admitted":swarm.peers.contains_key(&id),
                    "current":swarm.known_peers.target(addr).verify(id).is_ok(),
                }}));
                conformance::trace_model("bep_0055_identity", 55, trace);
            }
        }
    }
    Ok(())
}
