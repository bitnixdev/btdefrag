use super::*;
use crate::bep::conformance::trace_model;
use crate::tracker::Population;
use btdefrag_web_types::SwarmSnapshot;
use serde_json::json;
use tokio::time::advance;

fn view(total: u32) -> LivePeers {
    let live = LivePeers::default();
    live.start(total);
    live
}

fn snapshot(live: &LivePeers) -> SwarmSnapshot {
    LivePeers::snapshot([live.clone()]).unwrap()
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0003_swarm() {
    let live = view(2);
    live.connected([1; 20], None, Direction::Inbound, false);
    live.observe(&PeerEvent::PeerHaveAll { peer_id: [1; 20] });
    let observed = || {
        let s = snapshot(&live);
        json!({"connected":s.peers.len(),"seeders":s.seeders,
            "unknown":s.unknown_inventories(),"halves":(s.availability.unwrap()*2.0) as u32})
    };
    let mut run = vec![json!({"state":observed()})];
    let choices = ["Gone", "Unknown", "Empty", "First", "Last", "Both"];
    for a in choices {
        for b in choices {
            for (peer_id, report) in [([2; 20], a), ([3; 20], b)] {
                live.observe(&PeerEvent::Disconnected { peer_id });
                if report == "Gone" {
                    continue;
                }
                live.connected(peer_id, None, Direction::Outbound, true);
                live.observe(&match report {
                    "Unknown" => continue,
                    "Empty" => PeerEvent::PeerHaveNone { peer_id },
                    "First" => PeerEvent::PeerHave {
                        peer_id,
                        piece_index: 0,
                    },
                    "Last" => PeerEvent::PeerBitfield {
                        peer_id,
                        bitfield: vec![0x40],
                    },
                    "Both" => PeerEvent::PeerBitfield {
                        peer_id,
                        bitfield: vec![0xc0],
                    },
                    _ => unreachable!(),
                });
            }
            run.push(json!({"action":"inventory","args":[a,b],"state":observed()}));
        }
    }
    trace_model("bep_0003_swarm", 3, run);
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0015_counts() {
    let live = view(1);
    let observed = || {
        let report = snapshot(&live).tracker;
        json!({"known":report.is_some(),"seeders":report.map_or(0, |r|r.seeders),
            "leechers":report.map_or(0, |r|r.leechers)})
    };
    let mut run = vec![json!({"state":observed()})];
    for switched in [false, true] {
        for seeders in 0..3 {
            for leechers in 0..3 {
                for known in [false, true, false] {
                    live.announced(&AnnounceResponse {
                        population: known.then_some(Population { seeders, leechers }),
                        interval: std::num::NonZeroU32::new(30),
                        peers: Vec::new(),
                        identities: Default::default(),
                        warning_message: None,
                        tracker_id: None,
                        external_ip: None,
                    });
                    run.push(json!({"action":"announce","args":[known,seeders,leechers],"state":observed()}));
                }
            }
        }
        if switched {
            live.clear();
        } else {
            advance(Duration::from_secs(30)).await;
        }
        run.push(json!({"action":"forget","args":[switched],"state":observed()}));
    }
    trace_model("bep_0015_counts", 15, run);
}

#[test]
fn distributed_copies_match_per_piece_counts_even_with_spare_bits() {
    use rand::{RngCore, SeedableRng, rngs::StdRng};
    let mut rng = StdRng::seed_from_u64(3);
    for total in 1u32..=130 {
        let live = view(total);
        let mut counts = vec![0u32; total as usize];
        for id in 1..=12 {
            let peer_id = [id; 20];
            live.connected(peer_id, None, Direction::Inbound, false);
            let mut bitfield = vec![0; total.div_ceil(8) as usize];
            rng.fill_bytes(&mut bitfield);
            for (piece, count) in counts.iter_mut().enumerate() {
                *count += u32::from((bitfield[piece / 8] >> (7 - piece % 8)) & 1);
            }
            let full = (0..total as usize).all(|i| bitfield[i / 8] & (0x80 >> (i % 8)) != 0);
            assert_eq!(
                live.observe(&PeerEvent::PeerBitfield { peer_id, bitfield }),
                full
            );
            let floor = *counts.iter().min().unwrap();
            let above = counts.iter().filter(|&&count| count > floor).count();
            let expected = f64::from(floor) + above as f64 / f64::from(total);
            assert_eq!(
                snapshot(&live).availability,
                Some(expected),
                "{total} pieces, {id} peers"
            );
        }
    }
}

#[test]
fn only_one_peers_own_last_missing_piece_is_a_seeder_sighting() {
    for total in [2, 7, 8, 9, 64, 129] {
        let live = view(total);
        let ids = [[11; 20], [12; 20]];
        for peer_id in ids {
            live.connected(peer_id, None, Direction::Inbound, false);
        }
        let have = |peer_id, piece_index| {
            live.observe(&PeerEvent::PeerHave {
                peer_id,
                piece_index,
            })
        };
        for i in 0..total {
            let peer = ids[(i % 2) as usize];
            assert!(!have(peer, i));
            assert!(!have(peer, i));
        }
        let s = snapshot(&live);
        assert_eq!((s.availability, s.seeders), (Some(1.0), 0));
        for i in (1..total).step_by(2) {
            assert_eq!(have(ids[0], i), i + 2 >= total);
        }
        let peer_id = ids[0];
        for piece in 0..total {
            let event = PeerEvent::PeerDontHave {
                peer_id,
                withdrawal: piece.into(),
            };
            assert!(!live.observe(&event));
            assert!(!live.observe(&event));
            assert_eq!(snapshot(&live).seeders, 0);
            assert!(have(peer_id, piece));
            assert!(!have(peer_id, piece));
            assert_eq!(snapshot(&live).seeders, 1);
        }
        live.observe(&PeerEvent::Disconnected { peer_id });
        assert!(!live.observe(&PeerEvent::PeerHaveAll { peer_id }));
    }
}

#[tokio::test(start_paused = true)]
async fn shared_peer_uses_latest_inventory_and_combines_live_payload_rates() {
    let seed = view(9);
    let download = view(9);
    let peer_id = *b"-qB4710-123456789012";
    let read = || LivePeers::snapshot([seed.clone(), download.clone()]).unwrap();
    seed.connected(peer_id, None, Direction::Outbound, false);
    seed.observe(&PeerEvent::PeerHaveAll { peer_id });
    seed.observe(&PeerEvent::BlockUploaded {
        peer_id,
        index: 0,
        bytes: 1500,
    });
    download.connected(
        peer_id,
        Some("[::1]:6881".parse().unwrap()),
        Direction::Inbound,
        true,
    );
    download.observe(&PeerEvent::PeerHaveAll { peer_id });
    download.observe(&PeerEvent::BlockDownloaded {
        peer_id,
        piece_index: 0,
        offset: 0,
        data: vec![0; 800],
    });
    download.observe(&PeerEvent::BlockUploaded {
        peer_id,
        index: 4,
        bytes: 500,
    });
    assert_eq!(read().availability, Some(1.0));
    advance(Duration::from_secs(2)).await;
    download.observe(&PeerEvent::PeerDontHave {
        peer_id,
        withdrawal: 8.into(),
    });
    let s = read();
    assert_eq!(
        (s.peers.len(), s.seeders, s.availability),
        (1, 0, Some(8.0 / 9.0))
    );
    let row = &s.peers[0];
    assert_eq!(row.client.as_deref(), Some("qBittorrent 4.7.1.0"));
    assert_eq!(row.address.as_deref(), Some("[::1]:6881"));
    assert!(row.inbound && row.utp);
    assert_eq!((row.upload_rate, row.download_rate), (1000, 400));
    advance(Duration::from_secs(3)).await;
    let idle = &read().peers[0];
    assert_eq!((idle.upload_rate, idle.download_rate), (0, 0));
    assert_eq!((idle.uploaded, idle.downloaded), (2000, 800));
    download.clear();
    assert_eq!(read().availability, Some(1.0));
    assert_eq!(read().peers[0].uploaded, 1500);
    seed.observe(&PeerEvent::Disconnected { peer_id });
    assert_eq!(read().availability, Some(0.0));
}

#[test]
fn unknown_reports_and_empty_domains_never_masquerade_as_seeds() {
    let peer_id = [0xff; 20];
    for total in [0, 9] {
        let live = view(total);
        live.connected(peer_id, None, Direction::Inbound, true);
        assert!(!live.observe(&PeerEvent::PeerHave {
            peer_id,
            piece_index: total,
        }));
        assert!(!live.observe(&PeerEvent::PeerBitfield {
            peer_id,
            bitfield: vec![0xff],
        }));
        let s = snapshot(&live);
        assert_eq!(
            (s.availability, s.seeders, s.unknown_inventories()),
            (None, 0, 1)
        );
        assert_eq!(s.peers[0].client, None);
        if total == 0 {
            assert!(!live.observe(&PeerEvent::PeerHaveAll { peer_id }));
            let empty = snapshot(&live);
            assert_eq!((empty.availability, empty.seeders), (None, 0));
        }
    }
    assert_eq!(client_label("\n\u{202e}\0\t"), None);
    assert_eq!(
        client_label(" Foo\nBar\u{202e} "),
        Some("FooBar".to_string())
    );
    assert_eq!(client_label(&"ø".repeat(81)).unwrap().chars().count(), 80);
}
