use super::*;
use btdefrag_web_types::{
    ConnectedPeer, SwarmSnapshot, SwarmUpdate, TorrentHistory, TrackerPopulation,
};

fn update(swarm: SwarmSnapshot) -> SwarmUpdate {
    SwarmUpdate {
        swarm,
        history: None,
    }
}

fn three_seeds() -> SwarmSnapshot {
    SwarmSnapshot {
        total_pieces: 20,
        seeders: 3,
        availability: Some(3.0),
        tracker: Some(TrackerPopulation {
            seeders: 42,
            leechers: 7,
        }),
        peers: (1..=3)
            .map(|i| ConnectedPeer {
                address: Some(format!("[2001:db8::{}]:51413", i)),
                client: Some("Example 1.0".into()),
                pieces: Some(20),
                inbound: false,
                utp: true,
                interested: false,
                uploaded: 4096,
                downloaded: 1048576,
                upload_rate: 128,
                download_rate: 65536,
            })
            .collect(),
    }
}

fn page(swarm: SwarmSnapshot) -> Arc<BrowsePage> {
    let mut page = sample_torrent(false);
    let data = Arc::make_mut(&mut page);
    data.active.as_mut().unwrap().peer_count = swarm.peers.len() as i64;
    data.details.as_mut().unwrap().swarm = Some(swarm);
    page
}

fn inspector(fake: &FakeBackend, width: f32) -> Runtime<UiState> {
    let mut rt = boot_runtime(
        fake,
        InfoHashHex::new(sample_hash()).browse(),
        (width, 800.),
        None,
    );
    assert!(fake.reply_next_library(Ok(page(three_seeds()))));
    let _ = rt.frame(0.032);
    let _ = rt.frame(0.080);
    rt
}

fn history() -> TorrentHistory {
    TorrentHistory {
        downloaded: 5368709120,
        uploaded: 15360,
        last_seeder_seen_at: Some("2027-01-01T23:59:59.000Z".into()),
        last_download_at: Some("2027-01-02T00:00:01.250Z".into()),
        last_upload_at: Some("2027-01-02T00:00:02.500Z".into()),
    }
}

#[test]
fn lifetime_totals_refresh_independently_and_remain_visible_after_stop() {
    for width in [320., 940., 1280.] {
        for stopped in [false, true] {
            let fake = FakeBackend::new();
            let mut rt = if stopped {
                let rt = boot_runtime(
                    &fake,
                    InfoHashHex::new(sample_hash()).browse(),
                    (width, 800.),
                    None,
                );
                let mut page = sample_torrent(false);
                let data = Arc::make_mut(&mut page);
                let active = data.active.as_mut().unwrap();
                active.state = "stopped".into();
                active.uploaded = history().uploaded;
                active.peer_count = 0;
                data.details.as_mut().unwrap().history = Some(history());
                assert!(fake.reply_next_library(Ok(page)));
                rt
            } else {
                let mut rt = inspector(&fake, width);
                // The same connected peers, first with no saved events, then
                // with activity that has reached the database.
                for saved in [TorrentHistory::default(), history()] {
                    let _ = rt.frame(2.);
                    let update = SwarmUpdate {
                        swarm: three_seeds(),
                        history: Some(saved.clone()),
                    };
                    assert!(fake.reply_next_swarm(Ok(Some(update))));
                    let _ = rt.frame(0.032);
                    if saved.downloaded == 0 {
                        assert!(
                            rt.accessibility_json()
                                .to_string()
                                .matches("Unknown")
                                .count()
                                >= 3
                        );
                    }
                }
                assert_eq!(
                    rt.state
                        .library()
                        .ready()
                        .unwrap()
                        .active
                        .as_ref()
                        .unwrap()
                        .uploaded,
                    history().uploaded
                );
                rt
            };
            let _ = rt.frame(0.032);
            rt.settle_all();
            let _ = rt.frame(0.032);
            let text = rt.accessibility_json().to_string();
            assert_eq!(text.contains("Example 1.0"), !stopped);
            let elements = rt.elements();
            let [left, _, w, _] = elements
                .iter()
                .find(|el| el.key.as_deref() == Some("torrent-info"))
                .unwrap()
                .rect;
            for expected in [
                "5.0 GiB",
                "15.0 KiB",
                "Last seeder seen",
                "Last download",
                "Last upload",
                "2027-01-01 23:59:59.000 UTC",
                "2027-01-02 00:00:01.250 UTC",
                "2027-01-02 00:00:02.500 UTC",
            ] {
                assert!(
                    text.contains(expected),
                    "{width}px, stopped={stopped}, missing {expected}"
                );
                assert!(
                    elements.iter().any(|el| {
                        let [x, _, size, h] = el.rect;
                        el.text.as_deref() == Some(expected)
                            && x >= left
                            && x + size <= left + w + 1.
                            && size > 0.
                            && h > 0.
                    }),
                    "{width}px, outside inspector: {expected}"
                );
            }
            clear_event_subscription();
        }
    }
}

#[test]
fn inspector_separates_tracker_counts_from_connected_copies_and_transfer_rates() {
    for width in [320., 940., 1280.] {
        let fake = FakeBackend::new();
        let rt = inspector(&fake, width);
        let text = rt.accessibility_json().to_string();
        for expected in [
            "Connected peers (3)",
            "Availability",
            "3.0",
            "Seeders",
            "42 seeders",
            "7 leechers",
            "[2001:db8::3]:51413",
            "Example 1.0",
            "µTP",
            "4.0 KiB",
            "1.0 MiB",
            "128 B/s",
            "64.0 KiB/s",
        ] {
            assert!(text.contains(expected), "{width}px missing {expected}");
        }
        assert!(rt.find("torrent-has-pieces").is_some());
        assert!(rt.find("copy-tracker-0").is_some());
        clear_event_subscription();
    }
}

#[test]
fn idle_seed_details_poll_without_reloading_the_file_window() {
    let fake = FakeBackend::new();
    let mut rt = inspector(&fake, 1280.);
    let _ = rt.frame(2.);
    assert_eq!(fake.pending_count(), 1);
    assert!(
        matches!(fake.history().last(), Some(FakeRequest::Swarm {hash,..})
        if hash.swarm_path() == format!("/api/torrents/{}/swarm", sample_hash()))
    );
    // Slow responses never queue a full-page poll.
    let _ = rt.frame(4.);
    assert_eq!(fake.pending_count(), 1);
    let mut current = three_seeds();
    current.peers.truncate(1);
    current.peers[0].pieces = None;
    current.peers[0].client = None;
    current.peers[0].upload_rate = 0;
    current.availability = None;
    current.seeders = 0;
    current.tracker = None;
    assert!(fake.reply_next_swarm(Ok(Some(update(current)))));
    let _ = rt.frame(0.016);
    let text = rt.accessibility_json().to_string();
    for expected in [
        "Connected peers (1)",
        "Unknown client",
        "Pieces unknown",
        "0 B/s",
    ] {
        assert!(text.contains(expected), "missing {expected}");
    }
    for gone in ["42 seeders", "[2001:db8::3]", "128 B/s"] {
        assert!(!text.contains(gone), "stale {gone}");
    }
    assert_eq!(
        rt.state
            .library()
            .ready()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .peer_count,
        1
    );
    assert_eq!(fake.pending_count(), 0);
    let _ = rt.frame(2.);
    assert!(matches!(
        fake.history().last(),
        Some(FakeRequest::Swarm { .. })
    ));
    rt.click("close-torrent");
    assert!(fake.reply_next_library(Ok(shared(false))));
    let _ = rt.frame(0.032);
    assert!(fake.reply_next_swarm(Ok(Some(update(three_seeds())))));
    let _ = rt.frame(8.);
    assert_eq!(fake.pending_count(), 0);
    assert!(!rt.accessibility_json().to_string().contains("Example 1.0"));
    assert!(rt.state.library().ready().unwrap().details.is_none());
    clear_event_subscription();
}

#[test]
fn a_mutation_or_ended_view_refreshes_the_page_once_during_a_swarm_poll() {
    for changed in [false, true] {
        let fake = FakeBackend::new();
        let mut rt = inspector(&fake, 1280.);
        let _ = rt.frame(2.);
        if changed {
            fake.emit_data_changed();
            fake.emit_data_changed();
            let _ = rt.frame(0.016);
        }
        assert_eq!(fake.pending_count(), 1);
        assert!(fake.reply_next_swarm(Ok(changed.then(three_seeds).map(update))));
        let _ = rt.frame(0.032);
        assert_eq!(fake.pending_count(), 1);
        assert!(fake.reply_next_library(Ok(sample_torrent(false))));
        let _ = rt.frame(0.016);
        let _ = rt.frame(5.);
        assert_eq!(fake.pending_count(), 0);
        clear_event_subscription();
    }
}

#[test]
fn partial_availability_is_a_lower_bound_until_every_peer_reports() {
    let fake = FakeBackend::new();
    let mut rt = inspector(&fake, 320.);
    let _ = rt.frame(2.);
    let mut current = three_seeds();
    current.availability = Some(1.95);
    current.seeders = 1;
    current.peers[0].pieces = None;
    current.peers[1].pieces = Some(19);
    current.peers[1].interested = true;
    current.peers[1].client = Some("a".repeat(80));
    let address = "[2001:db8:1234:5678:1234:5678:1234:5678]:51413";
    current.peers[1].address = Some(address.into());
    assert!(fake.reply_next_swarm(Ok(Some(update(current)))));
    let _ = rt.frame(0.032);
    rt.settle_all();
    let _ = rt.frame(0.016);
    let elements = rt.elements();
    let [left, _, width, _] = elements
        .iter()
        .find(|e| e.key.as_deref() == Some("torrent-info"))
        .unwrap()
        .rect;
    for text in [address, &"a".repeat(80), "19 / 20 pieces"] {
        let [x, _, w, h] = elements
            .iter()
            .find(|e| e.text.as_deref() == Some(text))
            .unwrap()
            .rect;
        assert!(
            w > 0. && h > 0. && x >= left && x + w <= left + width + 1.,
            "{text} at {x} + {w}, panel {left} + {width}"
        );
    }
    let text = rt.accessibility_json().to_string();
    for expected in [
        "≥1.95",
        "19 / 20 pieces",
        "Interested",
        "Waiting for piece lists from 1 peer",
    ] {
        assert!(text.contains(expected), "missing {expected}");
    }
    clear_event_subscription();
}
