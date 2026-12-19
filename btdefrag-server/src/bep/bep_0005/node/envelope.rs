//! Measure ordinary and topic KRPC over the same three live listeners.
//! Peer and routing tables start full. BEP 44 stores, conditional gets,
//! and the BEP 50 contact handshake use real UDP packets.
use super::*;
use crate::bep::{
    bep_0003::bencode::Bencoded,
    bep_0044::{ImmutableItem, MutableItem, MutableTarget},
    bep_0050::Subscription,
    conformance::trace_model,
};
use anyhow::{Context, ensure};
use serde_bencode::value::Value::{self, Bytes, Dict, Int, List};
use serde_json::json;

type Fields = HashMap<Vec<u8>, Value>;

struct Socket {
    name: &'static str,
    remote: SocketAddr,
    id: NodeId,
    client: UdpSocket,
}

impl Socket {
    async fn send(
        &self,
        method: &[u8],
        mut args: Fields,
        tid: &[u8],
        topic: Option<[u8; 20]>,
    ) -> Result<()> {
        args.insert(b"id".to_vec(), Bytes(vec![0xe1; 20]));
        let mut packet = Fields::from([
            (b"a".to_vec(), Dict(args)),
            (b"q".to_vec(), Bytes(method.to_vec())),
            (b"ro".to_vec(), Int(1)),
            (b"t".to_vec(), Bytes(tid.to_vec())),
            (b"y".to_vec(), Bytes(b"q".to_vec())),
        ]);
        if let Some(c) = topic {
            packet.insert(b"c".to_vec(), Bytes(c.to_vec()));
        }
        let wire = serde_bencode::to_bytes(&Dict(packet))?;
        ensure!(wire.len() <= 1024, "test must send a BEP 32 packet");
        self.client.send_to(&wire, self.remote).await?;
        Ok(())
    }

    async fn roundtrip(
        &self,
        method: &[u8],
        args: Fields,
        width: usize,
        topic: Option<[u8; 20]>,
    ) -> Result<Packet> {
        let tid = vec![42; width];
        self.send(method, args, &tid, topic).await?;
        // A regular ping on the same socket observes a dropped reply
        // without treating scheduler delays as negative observations.
        self.send(b"ping", Fields::new(), b"barrier", None).await?;
        let mut reply = Packet::default();
        loop {
            let mut buf = [0; 1500];
            let (size, source) =
                tokio::time::timeout(Duration::from_secs(3), self.client.recv_from(&mut buf))
                    .await??;
            let Dict(mut header) = serde_bencode::from_bytes(&buf[..size])? else {
                anyhow::bail!("invalid header")
            };
            if header.get(b"t".as_slice()) == Some(&Bytes(b"barrier".to_vec())) {
                return Ok(reply);
            }
            ensure!(reply.size == 0, "duplicate response");
            let body = match header.remove(b"r".as_slice()) {
                Some(Dict(body)) => body,
                _ => Fields::new(),
            };
            reply = Packet {
                size,
                source: Some(source),
                tid: tid.clone(),
                original: Bencoded::new(&buf[..size])
                    .dictionary_value(b"r")?
                    .map(ToOwned::to_owned),
                header,
                body,
            };
        }
    }

    async fn join(&self, item: &MutableItem) -> Result<()> {
        // A topic contact becomes eligible only after responding to
        // the overlay's own GET on this listener and transaction.
        let mut buffer = [0; 1500];
        let (len, sender) =
            tokio::time::timeout(Duration::from_secs(3), self.client.recv_from(&mut buffer))
                .await??;
        ensure!(sender == self.remote && len <= 1024);
        let Dict(get) = serde_bencode::from_bytes(&buffer[..len])? else {
            anyhow::bail!("missing topic probe")
        };
        ensure!(get[b"q".as_slice()] == Bytes(b"get".to_vec()));
        ensure!(get[b"c".as_slice()] == Bytes(item.target().to_vec()));
        let reply = Dict(Fields::from([
            (b"c".to_vec(), get[b"c".as_slice()].clone()),
            (b"t".to_vec(), get[b"t".as_slice()].clone()),
            (b"y".to_vec(), Bytes(b"r".to_vec())),
            (
                b"r".to_vec(),
                Dict(Fields::from([
                    (b"id".to_vec(), Bytes(vec![0xe1; 20])),
                    (b"seq".to_vec(), Int(item.sequence())),
                    (b"token".to_vec(), Bytes(vec![7; 20])),
                ])),
            ),
        ]));
        self.client
            .send_to(&serde_bencode::to_bytes(&reply)?, sender)
            .await?;
        Ok(())
    }

    async fn store(&self, target: [u8; 20], mut proposal: Fields) -> Result<()> {
        let request = Fields::from([(b"target".to_vec(), Bytes(target.to_vec()))]);
        let mut page = self.roundtrip(b"get", request, 4, None).await?;
        let token = page
            .body
            .remove(b"token".as_slice())
            .context("no write token")?;
        proposal.insert(b"token".to_vec(), token);
        let result = self.roundtrip(b"put", proposal, 4, None).await?;
        ensure!(
            result.body.get(b"id".as_slice()) == Some(&Bytes(self.id.to_vec())),
            "put failed {:?}",
            result.header
        );
        Ok(())
    }
}

/// A GET reply has no salt. Carry the expected signed revision so the
/// observer can verify its exact bytes against the reader's own identity.
enum Expected<'a> {
    Omitted,
    Plain(&'a ImmutableItem),
    Signed(&'a MutableItem),
}

impl Expected<'_> {
    fn matches(self, body: Option<&[u8]>, value: Option<&[u8]>) -> Result<bool> {
        Ok(match self {
            Self::Omitted => value.is_none(),
            Self::Plain(item) => value == Some(item.as_ref()),
            Self::Signed(item) => {
                let owner = MutableTarget::salted(item.public_key(), item.salt())?;
                body.is_some_and(
                    |wire| matches!(owner.from_reply(wire), Ok(Some(found)) if &found == item),
                )
            }
        })
    }
}

#[derive(Default)]
struct Packet {
    original: Option<Vec<u8>>,
    size: usize,
    source: Option<SocketAddr>,
    tid: Vec<u8>,
    header: Fields,
    body: Fields,
}

impl Packet {
    fn observe(
        &self,
        via: &Socket,
        expected: Expected<'_>,
        topic: Option<[u8; 20]>,
    ) -> Result<serde_json::Value> {
        if self.size == 0 {
            return Ok(json!({"matched":false}));
        }
        let requester = via.client.local_addr()?;
        let mut caller = match requester.ip() {
            IpAddr::V4(v4) => v4.octets().to_vec(),
            IpAddr::V6(v6) => v6.octets().to_vec(),
        };
        caller.extend(requester.port().to_be_bytes());
        let bytes = |key: &[u8]| match self.body.get(key) {
            Some(Bytes(b)) => b.as_slice(),
            _ => &[],
        };
        let int = |key: &[u8]| match self.body.get(key) {
            Some(Int(n)) => *n,
            _ => 0,
        };
        let n4 = bytes(b"nodes");
        let n6 = bytes(b"nodes6");
        ensure!(n4.len().is_multiple_of(26) && n6.len().is_multiple_of(38));
        let peers = if let Some(List(peers)) = self.body.get(b"values".as_slice()) {
            ensure!(
                peers
                    .iter()
                    .all(|p| matches!(p,Bytes(b) if b.len()==caller.len()))
            );
            !peers.is_empty()
        } else {
            false
        };
        let filters = [bytes(b"BFsd"), bytes(b"BFpe")];
        ensure!(
            filters.iter().all(|f| f.is_empty())
                || filters
                    .iter()
                    .all(|f| f.len() == 256 && f.iter().any(|b| *b != 0))
        );
        let samples = bytes(b"samples");
        if int(b"num") > 0 {
            let (keys, tail) = samples.as_chunks::<20>();
            ensure!(
                tail.is_empty()
                    && !keys.is_empty()
                    && keys.iter().all(|key| key[0] < 64 && *key == [key[0]; 20])
            );
            ensure!(keys.iter().collect::<HashSet<_>>().len() == keys.len());
        }
        let wire = self.original.as_deref();
        let raw = wire
            .map(|body| Bencoded::new(body).dictionary_value(b"v"))
            .transpose()?
            .flatten();
        let mut intact = expected.matches(wire, raw)?;
        // Zero is a real first revision. A missing field has its own
        // observation, and malformed fields must match neither state.
        let sequence = match self.body.get(b"seq".as_slice()) {
            None => -1,
            Some(Int(n)) if *n >= 0 => *n,
            _ => -2,
        };
        let length = match self.header.get(b"t".as_slice()) {
            Some(Bytes(tid)) => tid.len(),
            _ => 0,
        };
        let error = match self.header.get(b"e".as_slice()) {
            Some(List(parts)) => match parts.as_slice() {
                [Int(code), Bytes(_)] => *code,
                _ => -1,
            },
            _ => 0,
        };
        let tagged = self.header.get(b"c".as_slice());
        let (local, other) = if requester.is_ipv6() {
            (n6, n4)
        } else {
            (n4, n6)
        };
        let member = tagged.is_some()
            && other.is_empty()
            && local.strip_prefix(&[0xe1; 20]) == Some(caller.as_slice());
        let kind = if error == 0 { b"r" } else { b"e" };
        intact &= !self.body.contains_key(b"salt".as_slice())
            && !self.body.contains_key(b"cas".as_slice())
            && self.header.get(b"y".as_slice()) == Some(&Bytes(kind.to_vec()));
        Ok(json!({
            "source":if self.source==Some(via.remote){via.name}else{"wrong"},
            "bounded":self.size<=1024,
            "length":length, "error":error,
            "member":member,
            "caller":self.header.get(b"ip".as_slice())==Some(&Bytes(caller)),
            "identity":bytes(b"id")==via.id.as_bytes(),
            "matched":self.header.get(b"t".as_slice())==Some(&Bytes(self.tid.clone())),
            "contacts":!n4.is_empty()&&!n6.is_empty(),
            "peers":peers,
            "filters":!filters[0].is_empty(),
            "population":int(b"num"),
            "token":!bytes(b"token").is_empty(),
            "value":raw.map_or(0,|v|v.len()),
            "sequence":sequence,
            "key":self.body.contains_key(b"k".as_slice()),
            "signature":self.body.contains_key(b"sig".as_slice()),
            "intact":intact && tagged==topic.map(|c|Bytes(c.to_vec())).as_ref(),
            "tagged":tagged.is_some()
        }))
    }
}

/// Keep each actor's route and the loopback bootstrap endpoints open
/// for the entire trace. No probe can leave these loopback sockets.
struct Listeners {
    sockets: Vec<Socket>,
    _shutdown: tokio_util::sync::DropGuard,
    _routes: Vec<NodeRoute>,
    _contacts: Vec<UdpSocket>,
}

impl Listeners {
    async fn serving(update: &MutableItem) -> Result<Self> {
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone().drop_guard();
        let (mut nodes, mut routes, mut sockets, mut responders) = (vec![], vec![], vec![], vec![]);
        for (name, bind) in [
            ("first", "127.0.0.1:0"),
            ("other", "127.0.0.1:0"),
            ("v6", "[::1]:0"),
        ] {
            let (mut node, route) = DhtNode::bound(
                Datagrams::bind(bind.parse()?)?,
                NodeId::generate(),
                cancel.clone(),
            );
            for j in 1u8..=8 {
                let contact = UdpSocket::bind(bind).await?;
                node.routing_table.apply(RoutingEvent::NodeResponded {
                    id: NodeId::from([j; 20]),
                    addr: contact.local_addr()?,
                });
                responders.push(contact);
            }
            // Documentation IPs are compact peer payloads only. The DHT
            // never contacts them. The routing contacts remain loopback.
            for j in 0u8..64 {
                let addr = if route.local.is_ipv6() {
                    format!("[2001:db8::{j:x}]:6881")
                } else {
                    format!("192.0.2.{j}:6881")
                }
                .parse()?;
                node.peer_store.record([j; 20], addr, false);
                node.peer_store.record([0; 20], addr, j % 2 == 0);
            }
            sockets.push(Socket {
                name,
                id: node.own_id,
                remote: route.local,
                client: UdpSocket::bind(bind).await?,
            });
            nodes.push(node);
            routes.push(route);
        }
        assert_eq!(
            sockets.iter().map(|s| s.id).collect::<HashSet<_>>().len(),
            3
        );
        let peers = [false, true].map(|v6| Partner::family(&nodes, &routes, v6));
        for ((mut node, route), via) in nodes.into_iter().zip(&routes).zip(&sockets) {
            node.partner = peers[usize::from(route.local.is_ipv4())].clone();
            node.subscribe_to(Subscription::Publish(update.clone()))
                .await?;
            let probes = node
                .topics
                .discovered(&update.target(), &[via.client.local_addr()?]);
            node.send_topic_packets(probes).await;
            tokio::spawn(node.run());
            via.join(update).await?;
        }

        Ok(Self {
            sockets,
            _shutdown: shutdown,
            _routes: routes,
            _contacts: responders,
        })
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0032_envelope() -> Result<()> {
    use Expected::{Omitted, Plain, Signed};
    let data = |width: usize| serde_bencode::to_bytes(&Bytes(vec![4; width - 4]));
    let small = ImmutableItem::try_from(data(500)?.as_slice())?;
    let large = ImmutableItem::try_from(data(850)?.as_slice())?;
    let record = MutableItem::sign(&[5; 32], &[], 8, &data(765)?)?;
    let update = MutableItem::sign(&[5; 32], &[], 9, &data(695)?)?;
    let cluster = Listeners::serving(&update).await?;
    let sockets = &cluster.sockets;
    let first = &sockets[0];
    let start = first.roundtrip(b"ping", Fields::new(), 4, None).await?;
    let mut trace = vec![json!({"state":start.observe(first,Omitted,None)?})];
    for via in sockets {
        for item in [&small, &large] {
            via.store(
                item.target(),
                Fields::from([(b"v".to_vec(), serde_bencode::from_bytes(item.as_ref())?)]),
            )
            .await?;
        }
        via.store(record.target(), record.put_fields(&[], None)?)
            .await?;
        for wide in [false, true] {
            let salt = [0, 0xff, u8::from(wide)];
            let initial = MutableItem::sign(&[5; 32], &salt, 0, &data(128)?)?;
            let advanced = MutableItem::sign(&[5; 32], &salt, 1, &data(132)?)?;
            via.store(initial.target(), initial.put_fields(&[], None)?)
                .await?;
            for (op, key, expected) in [
                ("peers", [0; 20], Omitted),
                ("scrape", [0; 20], Omitted),
                ("sample", [0; 20], Omitted),
                ("small", small.target(), Plain(&small)),
                ("large", large.target(), Plain(&large)),
                ("signed", record.target(), Signed(&record)),
                ("latest", record.target(), Omitted),
                ("initial", initial.target(), Signed(&initial)),
                ("equal", initial.target(), Omitted),
                ("ahead", initial.target(), Omitted),
                ("advanced", initial.target(), Signed(&advanced)),
                ("topic", update.target(), Signed(&update)),
                ("current", update.target(), Omitted),
                ("excess", large.target(), Omitted),
            ] {
                let mut args = Fields::from([(
                    b"want".to_vec(),
                    List(vec![Bytes(b"n4".to_vec()), Bytes(b"n6".to_vec())]),
                )]);
                let method = match op {
                    "peers" | "scrape" => b"get_peers".as_slice(),
                    "sample" => b"sample_infohashes",
                    _ => b"get",
                };
                if op == "scrape" {
                    args.insert(b"scrape".to_vec(), Int(1));
                }
                if op == "advanced" {
                    via.store(initial.target(), advanced.put_fields(&[], Some(0))?)
                        .await?;
                }
                let since = match op {
                    "equal" | "advanced" => Some(0),
                    "ahead" => Some(1),
                    "latest" => Some(8),
                    "current" => Some(9),
                    _ => None,
                };
                if let Some(seq) = since {
                    args.insert(b"seq".to_vec(), Int(seq));
                }
                let field = if method == b"get_peers" {
                    b"info_hash".as_slice()
                } else {
                    b"target"
                };
                args.insert(field.to_vec(), Bytes(key.to_vec()));
                let topic = matches!(op, "topic" | "current").then_some(key);
                let width = if op == "excess" {
                    if wide { 160 } else { 128 }
                } else if !wide {
                    4
                } else if op == "large" {
                    64
                } else {
                    20
                };
                let reply = via.roundtrip(method, args, width, topic).await?;
                let state = reply.observe(via, expected, topic)?;
                trace.push(json!({"action":"ask","args":[via.name,op,wide],"state":state}));
            }
        }
    }
    trace_model("bep_0032_envelope", 32, trace);
    Ok(())
}
