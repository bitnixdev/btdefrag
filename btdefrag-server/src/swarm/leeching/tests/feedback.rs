use super::*;
use serde_json::json;

#[tokio::test]
async fn faster_peer_gets_more_work_but_never_exceeds_reqq() {
    let (mut swarm, _events, _commands) = test_swarm().await;
    tokio::time::pause();
    let slow = [1; 20];
    let fast = [2; 20];
    let _slow = add_unchoked_peer(&mut swarm, slow);
    let _fast = add_unchoked_peer(&mut swarm, fast);
    let sent = Instant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    for (id, blocks) in [(slow, 1), (fast, 48)] {
        let peer = swarm.peers.get_mut(&id).unwrap();
        for _ in 0..blocks {
            peer.flow.delivered(sent, 16384);
        }
    }
    swarm.maintain_flow();
    assert!(swarm.peers[&fast].capacity() > INITIAL_WINDOW);
    assert!(swarm.peers[&slow].capacity() < INITIAL_WINDOW);
    swarm.peers.get_mut(&fast).unwrap().request_window = 12;
    for i in 0..18 {
        swarm.dispatch_request(4, 16384 * i, 16384).await;
    }
    assert_eq!(swarm.peers[&fast].inflight.len(), 12);
    assert_eq!(swarm.peers[&slow].inflight.len(), 6);
}

#[tokio::test]
async fn rotate_only_one_idle_peer_when_a_replacement_is_dialable() {
    let (mut swarm, _events, _commands) = test_swarm().await;
    tokio::time::pause();
    let mut channels: Vec<_> = (0..MAX_PEERS)
        .map(|i| add_unchoked_peer(&mut swarm, [i as u8; 20]))
        .collect();
    let addr = "127.0.0.1:6882".parse().unwrap();
    swarm.known_peers.learn(addr, None);
    swarm.rotate_idle();
    tokio::time::advance(Duration::from_secs(90)).await;
    swarm
        .known_peers
        .redial
        .entry(addr)
        .or_default()
        .finish(true);
    swarm.rotate_idle();
    assert!(channels.iter_mut().all(|rx| rx.try_recv().is_err()));
    tokio::time::advance(CONNECT_INTERVAL).await;
    swarm.peers.get_mut(&[0; 20]).unwrap().serving = true;
    swarm
        .peers
        .get_mut(&[1; 20])
        .unwrap()
        .flow
        .delivered(Instant::now(), 16384);
    swarm.rotate_idle();
    assert!(channels[..2].iter_mut().all(|rx| rx.try_recv().is_err()));
    assert_eq!(
        channels
            .iter_mut()
            .filter_map(|rx| rx.try_recv().ok())
            .filter(|c| matches!(c, PeerCommand::Shutdown))
            .count(),
        1
    );
}

#[test]
fn unusable_contacts_never_consume_a_dial_slot() {
    let mut queue = DialQueue::default();
    for addr in [
        "0.0.0.0:65535",
        "[::]:6881",
        "[::ffff:0.0.0.0]:65535",
        "224.0.0.1:51413",
        "[ff02::1]:6881",
        "255.255.255.255:6881",
        "[::ffff:255.255.255.255]:6881",
        "192.0.2.1:0",
    ] {
        queue.learn(addr.parse().unwrap(), None);
    }
    let good = ["10.0.0.3:65535", "[::1]:6881", "[fe80::1%2]:6881"]
        .map(|addr| addr.parse::<SocketAddr>().unwrap());
    for addr in good {
        assert!(queue.learn(addr, None));
    }
    assert_eq!(queue.iter().copied().collect::<Vec<_>>(), good);
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0023_dials() {
    use rand::SeedableRng;
    let (mut swarm, _events, _commands) = test_swarm().await;
    tokio::time::pause();
    let mut rng = rand::rngs::StdRng::seed_from_u64(23);
    let mut observe = |s: &mut LeechingSwarm| {
        let batch = s.dial_batch();
        let mut prev = Instant::now();
        let mut slower = 0;
        let spaced = batch.iter().all(|(addr, _)| {
            let target = PeerTarget::Socket(s.known_peers.target(*addr));
            let next = s.known_peers.reserve_start(&target, &mut rng);
            let gap = next - prev;
            prev = next;
            if gap >= Duration::from_millis(180) {
                slower += 1;
                return gap <= Duration::from_millis(400);
            }
            (Duration::from_millis(40)..=Duration::from_millis(160)).contains(&gap)
        });
        let state = json!({"known":s.known_peers.len(),"scheduled":batch.len(),"spaced":spaced,"slower":slower});
        (state, batch)
    };
    for (kind, ip, port) in [
        ("Unicast", "192.0.2.1", 65535),
        ("Local", "10.0.0.1", 6881),
        ("Wildcard", "0.0.0.0", 65535),
        ("Broadcast", "255.255.255.255", 6881),
        ("Multicast", "224.0.0.1", 6881),
        ("NoPort", "192.0.2.1", 0),
    ] {
        for mapped in [false, true] {
            swarm.known_peers = DialQueue::default();
            let mut trace = vec![json!({"state":observe(&mut swarm).0})];
            let ip: std::net::Ipv4Addr = ip.parse().unwrap();
            let ip = if mapped {
                ip.to_ipv6_mapped().into()
            } else {
                ip.into()
            };
            let addr = SocketAddr::new(ip, port);
            swarm.known_peers.remember(addr.into(), None);
            swarm.discovered("[::1]:6881".parse().unwrap(), swarm.info_hash);
            let (state, batch) = observe(&mut swarm);
            trace.push(json!({"action":"offer","args":[kind,mapped],"state":state}));
            for (peer, _) in batch {
                swarm
                    .finish_dial(peer.into(), Err(anyhow::anyhow!("refused")))
                    .await;
            }
            tokio::time::advance(CONNECT_INTERVAL - Duration::from_millis(1)).await;
            swarm.discovered(addr, swarm.info_hash);
            trace.push(json!({"action":"failed","args":[],"state":observe(&mut swarm).0}));
            tokio::time::advance(Duration::from_millis(1)).await;
            trace.push(json!({"action":"retry","args":[],"state":observe(&mut swarm).0}));
            crate::bep::conformance::trace_model("bep_0023_dials", 23, trace);
        }
    }
}

#[tokio::test]
async fn repeated_discovery_cannot_bypass_the_endpoint_deadline() {
    let (mut swarm, _events, _commands) = test_swarm().await;
    tokio::time::pause();
    let addr = "127.0.0.1:6882".parse().unwrap();
    swarm.discovered(addr, swarm.info_hash);
    for delay in [30, 60, 120, 240, 480, 480] {
        assert_eq!(swarm.dial_batch().len(), 1);
        let target = PeerTarget::Socket(swarm.known_peers.target(addr));
        swarm
            .finish_dial(target, Err(anyhow::anyhow!("timeout")))
            .await;
        tokio::time::advance(Duration::from_secs(delay - 1)).await;
        swarm.discovered(addr, swarm.info_hash);
        assert!(swarm.dial_batch().is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0003_tail() {
    for original in [true, false] {
        let (mut swarm, mut events, _commands) = test_swarm().await;
        tokio::time::pause();
        let mut first = add_unchoked_peer(&mut swarm, [1; 20]);
        swarm.demand.send_modify(|jobs| {
            jobs.insert(1, Bitfield::from_indices(16, &[3]));
        });
        swarm.refresh_interest();
        swarm.dispatch_request(3, 0, 16384).await;
        let mut second = add_unchoked_peer(&mut swarm, [2; 20]);
        let state = |s: &LeechingSwarm, delivered: bool| json!({"first":!s.peers[&[1;20]].inflight.is_empty(),"second":!s.peers[&[2;20]].inflight.is_empty(),"delivered":delivered});
        let mut trace = vec![json!({"state":state(&swarm,false)})];
        swarm.maintain_flow();
        assert!(swarm.peers[&[2; 20]].inflight.is_empty());
        tokio::time::advance(Duration::from_secs(2)).await;
        swarm.maintain_flow();
        swarm.maintain_flow();
        trace.push(json!({"action":"race","args":[],"state":state(&swarm,false)}));
        for rx in [&mut first, &mut second] {
            assert!(matches!(
                rx.try_recv(),
                Ok(PeerCommand::RequestBlock {
                    index: 3,
                    begin: 0,
                    ..
                })
            ));
            assert!(rx.try_recv().is_err());
        }
        let (winner, loser) = if original { (1, 2) } else { (2, 1) };
        for id in [winner, loser] {
            swarm
                .handle_peer_event(PeerEvent::BlockDownloaded {
                    peer_id: [id; 20],
                    piece_index: 3,
                    offset: 0,
                    data: vec![id; 16384],
                })
                .await;
        }
        let delivered =
            matches!(events.try_recv(),Ok(SwarmEvent::BlockReceived{data,..}) if data[0]==winner);
        assert!(delivered && events.try_recv().is_err());
        let cancelled = if original { &mut second } else { &mut first };
        assert!(matches!(
            cancelled.try_recv(),
            Ok(PeerCommand::CancelBlock {
                index: 3,
                begin: 0,
                length: 16384
            })
        ));
        assert!(first.try_recv().is_err() && second.try_recv().is_err());
        trace.push(json!({"action":"arrive","args":[original],"state":state(&swarm,delivered)}));
        tokio::time::resume();
        crate::bep::conformance::trace_model("bep_0003_tail", 3, trace);
    }
}

#[tokio::test]
async fn interest_tracks_union_even_while_choked() {
    let (mut swarm, _events, _commands) = test_swarm().await;
    let id = [1; 20];
    let mut rx = add_unchoked_peer(&mut swarm, id);
    swarm
        .handle_peer_event(PeerEvent::PeerChoked { peer_id: id })
        .await;
    swarm
        .peer_bitfields
        .insert(id, Bitfield::from_indices(16, &[7]));
    swarm.demand.send_modify(|jobs| {
        jobs.clear();
        jobs.insert(5, Bitfield::from_indices(16, &[8]));
    });
    swarm.refresh_interest();
    assert!(matches!(rx.try_recv(), Ok(PeerCommand::SendNotInterested)));
    swarm
        .handle_peer_event(PeerEvent::PeerHave {
            peer_id: id,
            piece_index: 8,
        })
        .await;
    assert!(matches!(rx.try_recv(), Ok(PeerCommand::SendInterested)));
    swarm.demand.send_modify(|jobs| {
        jobs.insert(6, Bitfield::from_indices(16, &[7]));
        jobs.remove(&5);
    });
    swarm.refresh_interest();
    assert!(rx.try_recv().is_err());
    swarm.demand.send_modify(|jobs| jobs.clear());
    swarm.refresh_interest();
    assert!(matches!(rx.try_recv(), Ok(PeerCommand::SendNotInterested)));
}

#[tokio::test]
async fn rejected_work_moves_and_repeated_refusals_back_off() {
    let (mut swarm, _events, _commands) = test_swarm().await;
    tokio::time::pause();
    let id = [1; 20];
    let mut rx = add_unchoked_peer(&mut swarm, id);
    swarm.dispatch_request(3, 0, 16384).await;
    for wait in [2, 4, 8, 16, 32, 32] {
        assert!(matches!(
            rx.try_recv(),
            Ok(PeerCommand::RequestBlock { index: 3, .. })
        ));
        swarm
            .handle_peer_event(PeerEvent::RequestRejected {
                peer_id: id,
                index: 3,
                begin: 0,
                length: 16384,
            })
            .await;
        tokio::time::advance(Duration::from_secs(wait - 1)).await;
        swarm.retry_pending_requests().await;
        assert!(rx.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        swarm.retry_pending_requests().await;
        assert_eq!(swarm.peers[&id].inflight.len(), 1);
    }
    let mut alt = add_unchoked_peer(&mut swarm, [2; 20]);
    swarm
        .handle_peer_event(PeerEvent::RequestRejected {
            peer_id: id,
            index: 3,
            begin: 0,
            length: 16384,
        })
        .await;
    assert!(matches!(
        alt.try_recv(),
        Ok(PeerCommand::RequestBlock { index: 3, .. })
    ));
}
