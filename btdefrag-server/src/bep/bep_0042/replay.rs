use crate::bep::{
    bep_0005::{
        lookup::{IterativeLookup, LookupAction, LookupEvent},
        node::DhtNode,
        node_id::NodeId,
        rpc::{KrpcMessage, QueryKind, TransactionId},
    },
    conformance::trace_model,
};
use serde_bencode::value::Value;
use serde_json::json;
use std::{collections::VecDeque, net::SocketAddr, time::Duration};
use tokio::{net::UdpSocket, time::timeout};
use tokio_util::sync::CancellationToken;

#[test]
#[ignore = "requires spock"]
fn spock_bep_0042_lookup() {
    for bad in 1..=8 {
        let nodes = (1..=9u8)
            .map(|rank| {
                let mut id = [0; 20];
                id[19] = rank;
                let ip = if rank == bad {
                    "124.31.75.21"
                } else {
                    "127.0.0.1"
                };
                (
                    NodeId::from(id),
                    SocketAddr::new(ip.parse().unwrap(), 6880 + u16::from(rank)),
                )
            })
            .collect();
        let mut lookup = IterativeLookup::new(NodeId::from([0; 20]), nodes);
        let mut observations = vec![json!({"state":{"finished":lookup.is_converged()}})];
        let mut queries = VecDeque::from(lookup.start());
        observations.push(
            json!({"action":"start","args":[bad],"state":{"finished":lookup.is_converged()}}),
        );
        let mut heard = 0;
        while let Some(LookupAction::SendQuery { id, .. }) = queries.pop_front() {
            heard += 1;
            queries.extend(lookup.apply(LookupEvent::Response {
                from_id: id,
                nodes: vec![],
                peers: vec![],
                token: Some(vec![id[19]]),
            }));
            let mut state = json!({"finished":lookup.is_converged(),"heard":heard});
            if lookup.is_converged() {
                let mut ranks: Vec<_> = lookup
                    .announcements()
                    .map(|(id, addr, token)| {
                        assert_eq!(token, [id[19]]);
                        assert_eq!(addr.port(), 6880 + u16::from(id[19]));
                        id[19]
                    })
                    .collect();
                state["last"] = json!(ranks.contains(&9));
                ranks.retain(|&rank| rank != 9);
                state["eligible"] = json!(ranks);
                observations.push(json!({"action":"respond","args":[],"state":state}));
                break;
            }
            observations.push(json!({"action":"respond","args":[],"state":state}));
        }
        assert_eq!(observations.last().unwrap()["state"]["finished"], true);
        trace_model("bep_0042_lookup", 42, observations);
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0042_wire() -> anyhow::Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        let cancel = CancellationToken::new();
        let server = UdpSocket::bind(bind).await?;
        let client = UdpSocket::bind(bind).await?;
        client.connect(server.local_addr()?).await?;
        let local = client.local_addr()?;
        let mut packed = match local {
            SocketAddr::V4(v4) => v4.ip().octets().to_vec(),
            SocketAddr::V6(v6) => v6.ip().octets().to_vec(),
        };
        packed.extend(local.port().to_be_bytes());
        let (_handle, _) = DhtNode::start_with_socket(server, cancel.clone()).await?;
        let mut echo: &[u8] = &[];
        let mut observations = vec![json!({"state":{"width":echo.len()}})];
        let mut token = vec![];
        let id = NodeId::from([1; 20]);
        let info_hash = [2; 20];
        for (method, query) in [
            ("Ping", Some(QueryKind::Ping { id })),
            (
                "Find",
                Some(QueryKind::FindNode {
                    want: Default::default(),
                    id,
                    target: NodeId::from(info_hash),
                }),
            ),
            (
                "Peers",
                Some(QueryKind::GetPeers {
                    options: Default::default(),
                    want: Default::default(),
                    id,
                    info_hash,
                }),
            ),
            ("Announce", None),
            ("BadToken", None),
            ("Malformed", None),
            (
                "Unknown",
                Some(QueryKind::Unknown {
                    method: "custom".to_owned(),
                }),
            ),
        ] {
            let request = if method == "Malformed" {
                b"d1:ade1:q4:ping1:t2:421:y1:qe".to_vec()
            } else {
                let query = query.unwrap_or_else(|| QueryKind::AnnouncePeer {
                    seed: false,
                    id,
                    info_hash,
                    port: 6881,
                    token: if method == "Announce" {
                        token.clone()
                    } else {
                        vec![1]
                    },
                    implied_port: false,
                });
                KrpcMessage::Query {
                    transaction_id: TransactionId(b"42".to_vec()),
                    query,
                }
                .encode()?
            };
            client.send(&request).await?;
            let mut buf = [0; 1500];
            let size = timeout(Duration::from_secs(2), client.recv(&mut buf)).await??;
            let Value::Dict(fields) = serde_bencode::from_bytes(&buf[..size])? else {
                panic!("expected response envelope")
            };
            assert_eq!(fields[b"t".as_slice()], Value::Bytes(b"42".to_vec()));
            let code = match KrpcMessage::decode(&buf[..size])? {
                KrpcMessage::Error { code, .. } => code,
                KrpcMessage::Response { .. } => 0,
                _ => panic!("unexpected query"),
            };
            if method == "Peers"
                && let Value::Dict(reply) = &fields[b"r".as_slice()]
                && let Value::Bytes(value) = &reply[b"token".as_slice()]
            {
                token = value.clone();
            }
            echo = match fields.get(b"ip".as_slice()) {
                Some(Value::Bytes(value)) => value.as_slice(),
                _ => &[],
            };
            observations.push(json!({"action":"reply","args":[local.is_ipv6(),method],"state":{"width":echo.len(),"exact":echo==packed,"code":code}}));
        }
        cancel.cancel();
        trace_model("bep_0042_wire", 42, observations);
    }
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0042() {
    let vectors = [
        ("124.31.75.21", "5fbfbff10c5d6a4ec8a88e4c6ab4c28b95eee401"),
        ("21.75.31.124", "5a3ce9c14e7a08645677bbd1cfe7d8f956d53256"),
        ("65.23.51.170", "a5d43220bc8f112a3d426c84764f8c2a1150e616"),
        ("84.124.73.14", "1b0321dd1bb1fe518101ceef99462b947a01ff41"),
        ("43.213.53.83", "e56f6cbf5b7c4be0237986d5243b87aa6d51305a"),
        (
            "2606:4700:1ab:92fe::1",
            "508e97f10c5d6a4ec8a88e4c6ab4c28b95eee4ff",
        ),
        (
            "2001:4860:abcd:5555::1",
            "8aad7fc14e7a08645677bbd1cfe7d8f956d53240",
        ),
    ];
    let prefix = |id: NodeId| u32::from_be_bytes(id[..4].try_into().unwrap()) >> 11;
    let mut observations = vec![json!({"state":{"prefix":prefix(NodeId::from([0;20]))}})];
    for (index, (ip, hex_id)) in vectors.into_iter().enumerate() {
        let address = ip.parse().unwrap();
        let bytes: [u8; 20] = hex::decode(hex_id).unwrap().try_into().unwrap();
        let mut entropy = bytes;
        entropy[..2].fill(0);
        entropy[2] &= 7;
        let generated = NodeId::from(entropy).bound_to(address);
        for bit in 0..=160 {
            let mut flipped = bytes;
            if bit < 160 {
                flipped[bit / 8] ^= 128 >> (bit % 8);
            }
            let accepted = NodeId::from(flipped).valid_for(address);
            observations.push(json!({"action":"check","args":[index,bit],"state":{"prefix":prefix(generated),"accepted":accepted}}));
        }
        assert_eq!(generated.as_bytes()[2] & 7, bytes[2] & 7);
        assert_eq!(&generated.as_bytes()[3..], &bytes[3..]);
    }
    crate::bep::conformance::trace(42, observations);
}

#[test]
fn verification_exempts_local_subnets_without_exempting_adjacent_ranges() {
    let id = NodeId::from([0x6e; 20]);
    for ip in [
        "10.255.255.255",
        "172.16.0.1",
        "172.31.255.254",
        "192.168.0.1",
        "169.254.0.1",
        "127.0.0.2",
        "::1",
        "fc00::1",
        "fdff::1",
        "fe80::1",
        "::ffff:192.168.1.1",
    ] {
        assert!(id.valid_for(ip.parse().unwrap()), "{ip}");
    }
    for ip in [
        "11.0.0.1",
        "172.15.255.255",
        "172.32.0.1",
        "192.169.0.1",
        "169.253.0.1",
        "128.0.0.1",
        "2001:4860::1",
        "::ffff:124.31.75.21",
    ] {
        assert!(!id.valid_for(ip.parse().unwrap()), "{ip}");
    }
}

#[test]
fn all_salts_use_only_address_bits_selected_by_the_spec() {
    for salt in 0..=u8::MAX {
        let entropy = NodeId::from([salt; 20]);
        let mut ipv4 = std::net::Ipv4Addr::new(124, 31, 75, 21).octets();
        let id = entropy.bound_to(std::net::Ipv4Addr::from(ipv4).into());
        assert!(id.valid_for("::ffff:124.31.75.21".parse().unwrap()));
        for (byte, mask) in [0xfc, 0xf0, 0xc0, 0].into_iter().enumerate() {
            ipv4[byte] ^= mask;
            assert!(id.valid_for(std::net::Ipv4Addr::from(ipv4).into()));
        }
        let mut ipv6 = "2606:4700:1ab:92fe::1"
            .parse::<std::net::Ipv6Addr>()
            .unwrap()
            .octets();
        let id = entropy.bound_to(std::net::Ipv6Addr::from(ipv6).into());
        for (byte, mask) in [0xfe, 0xfc, 0xf8, 0xf0, 0xe0, 0xc0, 0x80, 0]
            .into_iter()
            .enumerate()
        {
            ipv6[byte] ^= mask;
            assert!(id.valid_for(std::net::Ipv6Addr::from(ipv6).into()));
        }
        ipv6[8..].fill(salt);
        assert!(id.valid_for(std::net::Ipv6Addr::from(ipv6).into()));
    }
}
