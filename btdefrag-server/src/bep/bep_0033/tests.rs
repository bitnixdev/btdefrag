use super::*;
use crate::bep::{
    bep_0005::{
        node_id::NodeId,
        rpc::{CompactNodeInfo, KrpcMessage, ResponseKind, TransactionId},
    },
    bep_0032::{MAX_PAYLOAD, Referrals},
    conformance,
};
use serde_bencode::value::Value::{Bytes, Dict, Int, List};
use serde_json::json;
use std::net::Ipv6Addr;

#[test]
fn published_mixed_address_vector() {
    let mut bloom = Bloom::default();
    for i in 0..=255 {
        bloom.include(IpAddr::from([192, 0, 2, i]));
    }
    for i in 0..1000 {
        bloom.include(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, i).into());
    }
    let expected = concat!(
        "F6C3F5EAA07FFD91BDE89F777F26FB2BFF37BDB8FB2BBAA2FD3DDDE7BACFFF75",
        "EE7CCBAEFE5EEDB1FBFAFF67F6ABFF5E43DDBCA3FD9B9FFDF4FFD3E9DFF12D1B",
        "DF59DB53DBE9FA5B7FF3B8FDFCDE1AFB8BEDD7BE2F3EE71EBBBFE93BCDEEFE14",
        "8246C2BC5DBFF7E7EFDCF24FD8DC7ADFFD8FFFDFDDFFF7A4BBEEDF5CB95CE81F",
        "C7FCFF1FF4FFFFDFE5F7FDCBB7FD79B3FA1FC77BFE07FFF905B7B7FFC7FEFEFF",
        "E0B8370BB0CD3F5B7F2BD93FEB4386CFDD6F7FD5BFAF2E9EBFFFFEECD67ADBF7",
        "C67F17EFD5D75EBA6FFEBA7FFF47A91EB1BFBB53E8ABFB5762ABE8FF237279BF",
        "EFBFEEF5FFC5FEBFDFE5ADFFADFEE1FB737FFFFBFD9F6AEFFEEE76B6FD8F72EF",
    );
    assert_eq!(hex::encode_upper(bloom.0), expected);
    assert!((bloom.estimate().unwrap() - 1224.9308).abs() < 0.0001);
}

#[test]
fn malformed_filters_and_saturated_unions_are_unusable() {
    for bad in [
        Int(5),
        Bytes(vec![0; 255]),
        Bytes(vec![0; 257]),
        Bytes(vec![255; 256]),
    ] {
        let mut body = Fields::from([(b"BFsd".to_vec(), Bytes(vec![0; 256]))]);
        assert!(Filters::parse(&body).is_err());
        body.insert(b"BFpe".to_vec(), bad);
        assert!(Filters::parse(&body).is_err());
    }
    let mut results = Census::default();
    assert!(results.estimate().is_err());
    for byte in [0x55, 0xaa] {
        let pair = Filters {
            seeds: Bloom([byte; WIDTH]),
            ..Default::default()
        };
        results.observe(Some(&pair), &[]);
    }
    assert!(results.estimate().is_err());
}

#[test]
fn a_scrape_includes_every_ip_even_when_noseed_and_packet_limits_apply() -> Result<()> {
    let entries = (1..=128).map(|i| (SocketAddr::from(([192, 0, 2, i], 6881)), i % 2 == 0));
    let request = PeerQuery::from(&Fields::from([
        (b"noseed".to_vec(), Int(1)),
        (b"scrape".to_vec(), Int(1)),
    ]));
    let (values, filters) = request.answer("192.0.2.1:42".parse()?, entries.clone(), 3);
    assert_eq!(
        values.into_iter().map(|v| v.addr).collect::<Vec<_>>(),
        entries
            .clone()
            .step_by(2)
            .take(3)
            .map(|(a, _)| a)
            .collect::<Vec<_>>()
    );
    let mut expected = Filters::default();
    for (addr, seed) in entries {
        expected.record(addr.ip(), seed);
    }
    assert_eq!(filters.as_deref(), Some(&expected));
    let plain = PeerQuery::from(&Fields::from([
        (b"noseed".to_vec(), Int(-1)),
        (b"scrape".to_vec(), Int(2)),
    ]));
    assert_eq!(plain, PeerQuery::default());
    Ok(())
}

#[test]
fn a_full_dual_stack_scrape_keeps_whole_filters_and_contacts() -> Result<()> {
    let id = NodeId::from([0x13; 20]);
    let mut body = Fields::new();
    for (key, addr) in [
        (b"nodes".as_slice(), "192.0.2.1:6881"),
        (b"nodes6", "[2001:db8::2]:6881"),
    ] {
        let entry = CompactNodeInfo {
            id,
            addr: addr.parse()?,
        };
        body.insert(key.to_vec(), Bytes(entry.encode().repeat(8)));
    }
    let (values, filters) = PeerQuery::SCRAPE.answer(
        "[::1]:1".parse()?,
        (1..=80).map(|i| {
            (
                SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, i), 6881)),
                i % 2 == 0,
            )
        }),
        50,
    );
    let answer = KrpcMessage::Response {
        transaction_id: TransactionId(vec![0x22; 32]),
        response: ResponseKind::GetPeers {
            id,
            nodes: Referrals::try_from(&body)?,
            token: vec![0x33; 20],
            values,
            filters: filters.clone(),
        },
    };
    let reply = answer.encode()?;
    assert!(reply.len() <= MAX_PAYLOAD);
    let KrpcMessage::Response {
        response:
            ResponseKind::GetPeers {
                nodes,
                filters: actual,
                values,
                ..
            },
        ..
    } = KrpcMessage::decode(&reply)?
    else {
        unreachable!()
    };
    assert_eq!(actual, filters);
    for v6 in [false, true] {
        assert!(!nodes.contacts(v6).is_empty());
    }
    assert!(!values.is_empty() && values.len() < 50);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn refresh_is_cached_and_bounded() {
    let mut cache = RecentScrapes::default();
    let first = Estimate {
        seeds: 1.0,
        peers: 3.0,
    };
    cache.remember([1; 20], first);
    tokio::time::advance(Duration::from_secs(269)).await;
    assert_eq!(cache.recent(&[1; 20]), Some(first));
    assert_eq!(cache.recent(&[2; 20]), None);
    tokio::time::advance(Duration::from_secs(62)).await;
    assert_eq!(cache.recent(&[1; 20]), None);
}

struct Reply {
    host: usize,
    sample: &'static str,
    token: bool,
}

impl Reply {
    fn wire(&self) -> Result<Vec<u8>> {
        let ips = [[192, 0, 2, 123], [192, 0, 2, 1]];
        let mut body = Fields::from([(b"id".to_vec(), Bytes(vec![1; 20]))]);
        if self.token {
            body.insert(b"token".to_vec(), Bytes(vec![1; 8]));
        }
        let mut addr = ips[self.host].to_vec();
        addr.extend_from_slice(&6881u16.to_be_bytes());
        body.insert(b"values".to_vec(), List(vec![Bytes(addr)]));
        if self.sample != "Legacy" {
            let mut bloom = vec![0; 256];
            for i in [[173, 375], [1855, 243]][self.host] {
                bloom[i / 8] |= 1 << (i % 8);
            }
            let (seeds, peers) = match self.sample {
                "Seeder" => (bloom, vec![0; 256]),
                "Leecher" => (vec![0; 256], bloom),
                "Broken" => (bloom, vec![0; 255]),
                _ => unreachable!(),
            };
            body.insert(b"BFsd".to_vec(), Bytes(seeds));
            body.insert(b"BFpe".to_vec(), Bytes(peers));
        }
        Ok(serde_bencode::to_bytes(&Dict(Fields::from([
            (b"t".to_vec(), Bytes(vec![1])),
            (b"y".to_vec(), Bytes(b"r".to_vec())),
            (b"r".to_vec(), Dict(body)),
        ])))?)
    }
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0033_union() -> Result<()> {
    for order in [
        ["Legacy", "Seeder", "Broken", "Leecher"],
        ["Broken", "Seeder", "Legacy", "Leecher"],
        ["Leecher", "Legacy", "Seeder", "Broken"],
    ] {
        let mut total = Census::default();
        let observe = |total: &Census, accepted: bool, writable: bool| {
            let count = total.estimate().unwrap_or(Estimate {
                seeds: 0.0,
                peers: 0.0,
            });
            json!({"accepted":accepted,"writable":writable,"seed_count":count.seeds.round() as u64,"peer_count":count.peers.round() as u64})
        };
        let mut trace = vec![json!({"state":observe(&total,false,false)})];
        for sample in order {
            for host in 0..2 {
                for token in [false, true] {
                    let raw = Reply {
                        host,
                        sample,
                        token,
                    }
                    .wire()?;
                    let (accepted, writable) = match KrpcMessage::decode(&raw) {
                        Ok(KrpcMessage::Response {
                            response:
                                ResponseKind::GetPeers {
                                    filters,
                                    values,
                                    token,
                                    ..
                                },
                            ..
                        }) => {
                            let mut partial = Census::default();
                            partial.observe(filters.as_deref(), &values);
                            total.combine(partial);
                            (true, !token.is_empty())
                        }
                        Err(_) => (false, false),
                        _ => panic!("unexpected KRPC message"),
                    };
                    trace.push(json!({"action":"receive","args":[host,sample,token],"state":observe(&total,accepted,writable)}));
                }
            }
        }
        conformance::trace_model("bep_0033_union", 33, trace);
    }
    Ok(())
}
