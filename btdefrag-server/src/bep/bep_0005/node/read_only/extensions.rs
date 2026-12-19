//! One live caller, two recipients. Mirror each KRPC request to an
//! unresponsive client and a serving node. Relay the serving reply back
//! unchanged so the live caller has to complete its ordinary operation.
use super::*;
use crate::bep::{
    bep_0044::{ImmutableItem, MutableTarget},
    bep_0050::Subscription,
};
use tokio::sync::watch;

impl Caller {
    async fn replies(&mut self, query: &[u8], id: NodeId) -> Result<Vec<Vec<u8>>> {
        let addr = self.socket.local_addr()?;
        self.node.routing_table = SharedTable::new(self.node.own_id);
        self.node.routing_table.idle_contact(id, addr);
        self.node.handle_incoming(query, addr).await;
        self.node.socket.send_to(b"end", addr).await?;
        let mut frames = Vec::new();
        loop {
            let mut buf = [0; MAX_PACKET_SIZE];
            let n = self.socket.recv(&mut buf).await?;
            if &buf[..n] == b"end" {
                return Ok(frames);
            }
            frames.push(buf[..n].to_vec());
        }
    }

    fn refreshed(&self) -> bool {
        self.node
            .routing_table
            .bootstrap_contacts()
            .into_iter()
            .next()
            .is_some()
    }
}

struct Relay {
    socket: UdpSocket,
    serving: Caller,
    quiet: Caller,
    log: Vec<serde_json::Value>,
}

impl Relay {
    async fn observe(&mut self, query: &[u8], topic: Option<bool>) -> Result<Option<Vec<u8>>> {
        let Value::Dict(wire) = serde_bencode::from_bytes(query)? else {
            panic!()
        };
        let Value::Dict(args) = &wire[b"a".as_slice()] else {
            panic!()
        };
        let Value::Bytes(id) = &args[b"id".as_slice()] else {
            panic!()
        };
        let id = NodeId::from(<[u8; 20]>::try_from(id.as_slice())?);
        let Value::Bytes(method) = &wire[b"q".as_slice()] else {
            panic!()
        };
        let readonly = wire.get(b"ro".as_slice()) == Some(&Value::Int(1));
        if topic.is_none() && !readonly {
            assert!(!wire.contains_key(b"ro".as_slice()));
        }
        let silent = self.quiet.replies(query, id).await?.is_empty() && !self.quiet.refreshed();
        let mut answer = None;
        let mut marked = false;
        let mut probed = false;
        let mut token = false;
        for bytes in self.serving.replies(query, id).await? {
            let Value::Dict(reply) = serde_bencode::from_bytes(&bytes)? else {
                panic!()
            };
            marked |= reply.contains_key(b"ro".as_slice());
            if reply.contains_key(b"q".as_slice()) {
                probed = true;
                continue;
            }
            assert_eq!(reply[b"t".as_slice()], wire[b"t".as_slice()]);
            assert_eq!(reply.get(b"c".as_slice()), wire.get(b"c".as_slice()));
            let Value::Dict(data) = &reply[b"r".as_slice()] else {
                panic!()
            };
            token = matches!(data.get(b"token".as_slice()), Some(Value::Bytes(v)) if !v.is_empty());
            assert!(answer.replace(bytes).is_none());
        }
        let mut state = json!({
            "queried":wire[b"y".as_slice()] == Value::Bytes(b"q".to_vec()),
            "readonly":readonly, "nested":args.contains_key(b"ro".as_slice()),
            "tagged":wire.contains_key(b"c".as_slice()), "silent":silent, "served":answer.is_some(),
            "refreshed":self.serving.refreshed(),"probed":probed,"marked_reply":marked
        });
        if let Some(integer) = topic {
            self.log
                .push(json!({"action":"topic","args":[integer],"state":state}));
        } else {
            let kind = match method.as_slice() {
                b"sample_infohashes" => "Sample",
                b"get_peers" if args.get(b"scrape".as_slice()) == Some(&Value::Int(1)) => "Scrape",
                b"get_peers" if args.get(b"noseed".as_slice()) == Some(&Value::Int(1)) => {
                    "SeedLookup"
                }
                b"announce_peer" if args.get(b"seed".as_slice()) == Some(&Value::Int(1)) => {
                    "Announce"
                }
                b"get" => "Fetch",
                b"put" => "Store",
                _ => panic!("unexpected method {method:?}"),
            };
            state["grant"] = json!(match (kind, token) {
                ("SeedLookup", true) => 1,
                ("Fetch", true) => 2,
                _ => 0,
            });
            self.log
                .push(json!({"action":"query","args":[kind],"state":state}));
        }
        Ok(answer)
    }

    async fn forward(&mut self) -> Result<()> {
        let mut bytes = [0; MAX_PACKET_SIZE];
        let (n, caller) = self.socket.recv_from(&mut bytes).await?;
        let reply = self
            .observe(&bytes[..n], None)
            .await?
            .expect("missing service");
        self.socket.send_to(&reply, caller).await?;
        Ok(())
    }

    async fn overlay(&mut self) -> Result<()> {
        let owner = MutableTarget::salted([8; 32], b"mode")?;
        let target = Value::Bytes(owner.target().to_vec());
        let (updates, _watch) = watch::channel(None);
        self.serving
            .node
            .subscribe_to(Subscription::Follow { owner, updates })
            .await?;
        for (integer, marker) in [
            (true, Value::Int(1)),
            (false, Value::Bytes(b"1".to_vec())),
            (true, Value::Int(1)),
        ] {
            let args = Dict::from([
                (b"id".to_vec(), Value::Bytes(REMOTE.to_vec())),
                (b"target".to_vec(), target.clone()),
            ]);
            let wire = Dict::from([
                (b"a".to_vec(), Value::Dict(args)),
                (b"c".to_vec(), target.clone()),
                (b"ro".to_vec(), marker),
                (b"t".to_vec(), Value::Bytes(b"50".to_vec())),
                (b"q".to_vec(), Value::Bytes(b"get".to_vec())),
                (b"y".to_vec(), Value::Bytes(b"q".to_vec())),
            ]);
            self.observe(&serde_bencode::to_bytes(&Value::Dict(wire))?, Some(integer))
                .await?;
        }
        Ok(())
    }

    async fn session(bind: &str, readonly: bool) -> Result<Vec<serde_json::Value>> {
        let stop = CancellationToken::new();
        let _guard = stop.clone().drop_guard();
        let node = DhtNode::start_all_with_mode(
            vec![Datagrams::bind(bind.parse()?)?],
            readonly.into(),
            stop,
        )?
        .unwrap();
        let quiet = Caller::open(bind, true).await?;
        let mut relay = Self {
            log: vec![
                json!({"state":{"silent":!quiet.refreshed()}}),
                json!({"action":"open","args":[readonly],"state":{"client":!node.serves_queries()}}),
            ],
            socket: UdpSocket::bind(bind).await?,
            serving: Caller::open(bind, false).await?,
            quiet,
        };
        relay.overlay().await?;
        let addr = relay.socket.local_addr()?;
        relay.serving.node.peer_store.record(TOPIC, addr, false);
        // A correlated unicast sample supplies the initial routing contact.
        tokio::try_join!(node.sample_infohashes(addr, TOPIC.into()), relay.forward())?;
        tokio::try_join!(node.scrape(TOPIC), relay.forward())?;
        node.announce_as(TOPIC, 6881, true).await?;
        relay.forward().await?;
        relay.forward().await?;
        assert!(
            relay
                .serving
                .node
                .peer_store
                .live(&TOPIC)
                .any(|(addr, seed)| seed && addr.port() == 6881)
        );
        let item = ImmutableItem::try_from(b"5:hello".as_slice())?;
        let publish = async {
            relay.forward().await?;
            relay.forward().await
        };
        let (stored, ()) = tokio::try_join!(node.put_immutable(&item), publish)?;
        assert_eq!(stored, 1);
        let (read, ()) = tokio::try_join!(node.get_immutable(item.target()), relay.forward())?;
        assert_eq!(read, Some(item));
        Ok(relay.log)
    }
}

#[tokio::test]
#[ignore = "requires spock"]
async fn spock_bep_0043_extensions() -> Result<()> {
    for bind in ["127.0.0.1:0", "[::1]:0"] {
        for readonly in [true, false] {
            let log = timeout(Duration::from_secs(5), Relay::session(bind, readonly)).await??;
            conformance::trace_model("bep_0043_extensions", 43, log);
        }
    }
    Ok(())
}
