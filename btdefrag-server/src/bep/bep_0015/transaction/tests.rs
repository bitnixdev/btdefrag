use super::*;
use anyhow::Context;
use serde_json::{Value, json};

fn announce() -> AnnounceRequest {
    AnnounceRequest {
        tracker_url: "udp://127.0.0.1:6969".into(),
        info_hash: [0x11; 20],
        peer_id: [0x22; 20],
        downloaded: 100,
        left: 200,
        uploaded: 300,
        event: AnnounceEvent::Started,
        key: 0x42,
        port: 6881,
        compact: true,
        numwant: None,
    }
}

#[test]
fn byte_order_field_widths_and_event_ids() -> Result<()> {
    let now = Instant::now();
    let lease = Lease {
        id: 0x1122334455667788,
        received: now,
    };
    let mut req = announce();
    let tx = Transaction::begin(Operation::Announce(&req), None, now);
    let packet = tx.packet()?;
    assert_eq!(packet.len(), 16);
    assert_eq!(&packet[..12], &[0, 0, 4, 23, 39, 16, 25, 128, 0, 0, 0, 0]);
    assert_eq!(&packet[12..16], &tx.transaction_id.to_be_bytes());
    for (event, code) in [
        (AnnounceEvent::None, 0u32),
        (AnnounceEvent::Completed, 1),
        (AnnounceEvent::Started, 2),
        (AnnounceEvent::Stopped, 3),
        (AnnounceEvent::Paused, 0),
    ] {
        req.event = event;
        let tx = Transaction::begin(Operation::Announce(&req), Some(lease), now);
        let packet = tx.packet()?;
        assert_eq!(packet.len(), 98);
        assert_eq!(&packet[..8], &lease.id.to_be_bytes());
        assert_eq!(&packet[8..12], &1u32.to_be_bytes());
        assert_eq!(&packet[12..16], &tx.transaction_id.to_be_bytes());
        assert_eq!(&packet[16..36], &[0x11; 20]);
        assert_eq!(&packet[36..56], &[0x22; 20]);
        assert_eq!(&packet[56..64], &100u64.to_be_bytes());
        assert_eq!(&packet[64..72], &200u64.to_be_bytes());
        assert_eq!(&packet[72..80], &300u64.to_be_bytes());
        assert_eq!(&packet[80..84], &code.to_be_bytes());
        assert_eq!(&packet[84..88], &[0; 4]);
        assert_eq!(&packet[88..92], &0x42u32.to_be_bytes());
        assert_eq!(&packet[92..96], &(-1_i32).to_be_bytes());
        assert_eq!(&packet[96..98], &6881u16.to_be_bytes());
    }
    req.numwant = Some(u32::MAX);
    assert!(
        Transaction::begin(Operation::Announce(&req), Some(lease), now)
            .packet()
            .is_err()
    );
    Ok(())
}

#[test]
fn clock_and_packet_boundaries() -> Result<()> {
    let req = announce();
    let start = Instant::now();
    let lease = Lease {
        id: 42,
        received: start,
    };
    let mut now = start;
    let mut tx = Transaction::begin(Operation::Announce(&req), Some(lease), now);
    for attempt in 0..=8 {
        let action = if attempt < 3 { 1u32 } else { 0 };
        assert_eq!(&tx.packet()?[8..12], &action.to_be_bytes());
        assert_eq!(tx.delay(), Duration::from_secs(15 << attempt));
        now += tx.delay();
        let next = tx.retry(now);
        if attempt == 8 {
            assert!(next.is_err());
            break;
        }
        tx = next?;
    }
    let ttl = Duration::from_secs(60);
    assert!(lease.fresh(start + ttl - Duration::from_nanos(1)));
    assert!(!lease.fresh(start + ttl));
    let hashes = [[0x31; 20], [0x42; 20]];
    for (request, cached, minimum) in [
        (Operation::Announce(&req), None, 16),
        (Operation::Announce(&req), Some(lease), 20),
        (Operation::Scrape(&hashes), Some(lease), 32),
    ] {
        let tx = Transaction::begin(request, cached, start);
        let mut valid = Vec::new();
        valid.put_u32(tx.action());
        valid.put_u32(tx.transaction_id);
        valid.resize(minimum, 0);
        for n in 0..minimum {
            assert!(tx.receive(&valid[..n], false, start).is_none());
        }
        assert!(tx.receive(&valid, false, start).is_some());
        valid[..4].copy_from_slice(&999u32.to_be_bytes());
        assert!(tx.receive(&valid, false, start).is_none());
    }
    Ok(())
}

impl Transaction<'_> {
    fn observe(&self, now: Instant) -> Value {
        let packet = self.packet().unwrap();
        let age = self
            .lease
            .map_or(60, |lease| now.duration_since(lease.received).as_secs());
        json!({"stage":u32::from_be_bytes(packet[8..12].try_into().unwrap()),
            "delay":self.delay().as_secs(),"age":age})
    }
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0015() -> Result<()> {
    let req = announce();
    let hashes = [[0x31; 20], [0x42; 20]];
    let mut run = vec![json!({"state":{"stage":5}})];
    let start = Instant::now();
    for operation in [Operation::Announce(&req), Operation::Scrape(&hashes)] {
        for age in 0..=60 {
            let mut now = start + Duration::from_secs(age);
            let lease = Lease {
                id: 42,
                received: start,
            };
            let mut tx = Transaction::begin(operation, Some(lease), now);
            run.push(
                json!({"action":"begin","args":[operation.action(),age],"state":tx.observe(now)}),
            );
            // A delayed error must not change the deadline, even during CONNECT.
            let mut old = Vec::new();
            old.put_u32(3);
            old.put_u32(tx.transaction_id.wrapping_add(1));
            let observed = if tx.receive(&old, false, now).is_none() {
                tx.observe(now)
            } else {
                json!({"stage":4})
            };
            run.push(json!({"action":"receive","args":[3,false],"state":observed}));
            let losses = match age {
                0 => 9,
                60 => 4,
                n => n % 3,
            };
            let mut sent = 0;
            loop {
                if sent < losses && (tx.lease.is_some() || sent >= 3 || age == 0) {
                    sent += 1;
                    now += tx.delay();
                    match tx.retry(now) {
                        Ok(retry) => {
                            tx = retry;
                            run.push(json!({"action":"timeout","args":[],"state":tx.observe(now)}));
                        }
                        Err(_) => {
                            run.push(
                                json!({"action":"timeout","args":[],"state":{"stage":4,"delay":0}}),
                            );
                            break;
                        }
                    }
                    continue;
                }
                let code = if age == 59 { 3 } else { tx.action() };
                let mut packet = Vec::new();
                packet.put_u32(code);
                packet.put_u32(tx.transaction_id);
                packet.resize(32, 0x55);
                let outcome = tx
                    .receive(&packet, false, now)
                    .context("expected correlated response")?;
                let observed = match &outcome {
                    Transition::Send(next) => next.observe(now),
                    Transition::Complete(_, _) => json!({"stage":3,"delay":0}),
                    Transition::Error(_) => json!({"stage":4,"delay":0}),
                };
                run.push(json!({"action":"receive","args":[code,true],"state":observed}));
                let Transition::Send(next) = outcome else {
                    break;
                };
                tx = next;
            }
        }
    }
    crate::bep::conformance::trace(15, run);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0015_datagram() {
    let req = announce();
    let hashes = [[0x31; 20], [0x42; 20]];
    let now = Instant::now();
    let lease = Lease {
        id: 42,
        received: now,
    };
    let observe = |transition: Option<Transition<'_>>| {
        let records = match &transition {
            Some(Transition::Complete(_, Reply::Announced(r))) => r.peers.len(),
            Some(Transition::Complete(_, Reply::Scraped(rows))) => rows.len(),
            _ => 0,
        };
        json!({"accepted":transition.is_some(),"records":records,
            "failed":matches!(transition,Some(Transition::Error(_)))})
    };
    let request = Transaction::begin(Operation::Announce(&req), None, now);
    let mut run = vec![json!({"state":observe(request.receive(&[],false,now))})];
    for (expected, operation, cached) in [
        (0u32, Operation::Announce(&req), None),
        (1, Operation::Announce(&req), Some(lease)),
        (2, Operation::Scrape(&hashes), Some(lease)),
    ] {
        let tx = Transaction::begin(operation, cached, now);
        for (kind, code, minimum, length) in [
            ("connect", 0u32, 16, 16),
            ("ipv4", 1, 20, 32),
            ("ipv6", 1, 20, 56),
            ("scrape", 2, 32, 32),
            ("failure", 3, 8, 8),
        ] {
            for mask in 0..8 {
                let matches = mask & 1 != 0;
                let short = mask & 2 != 0;
                let extended = mask & 4 != 0;
                let mut packet = Vec::new();
                packet.put_u32(code);
                packet.put_u32(if matches {
                    tx.transaction_id
                } else {
                    tx.transaction_id.wrapping_add(1)
                });
                packet.resize(length + usize::from(extended), 1);
                if short {
                    packet.truncate(minimum - 1);
                }
                let state = observe(tx.receive(&packet, kind == "ipv6", now));
                run.push(json!({"action":"read","args":[kind,expected,matches,short,extended],"state":state}));
            }
        }
    }
    crate::bep::conformance::trace_model("bep_0015_datagram", 15, run);
}
