use super::*;
use crate::bep::conformance;
use serde_json::json;
use std::collections::HashSet;

const DICT: &[u8] = b"d1:ai1e1:bi2ee";

struct Participant {
    topic: Topic,
    watch: watch::Receiver<Option<MutableItem>>,
}

impl Participant {
    fn following(salt: &[u8]) -> Result<Self> {
        let sample = MutableItem::sign(&[3; 32], salt, 0, DICT)?;
        let mut topic = Topic::new(
            MutableTarget::salted(sample.public_key(), salt)?,
            "127.0.0.1:7000".parse()?,
            [0; 20].into(),
        );
        for i in [1u8, 2] {
            topic.routes.apply(RoutingEvent::NodeResponded {
                id: [i; 20].into(),
                addr: ([127, 0, 0, 1], 7000 + u16::from(i)).into(),
            });
        }
        let (events, watch) = watch::channel(None);
        topic.observers.push(events);
        Ok(Self { topic, watch })
    }

    fn sequence(&self) -> i64 {
        self.watch
            .borrow()
            .as_ref()
            .map_or(-1, MutableItem::sequence)
    }

    fn put(&mut self, salt: &[u8], seq: i64, problem: u8) -> Result<(i64, usize)> {
        let item = MutableItem::sign(&[3; 32], salt, seq, DICT)?;
        let sender = "127.0.0.1:7001".parse()?;
        let token = if problem == 1 {
            Vec::new()
        } else {
            self.topic.tokens.generate_token(&sender)
        };
        let mut fields = item.put_fields(&token, (problem == 4).then_some(45))?;
        if problem == 2 {
            fields.insert(b"sig".to_vec(), Value::Bytes(vec![0; 64]));
        }
        let mut incoming = Header {
            topic: self.topic.target,
            transaction: b"original",
            local: [1; 20].into(),
            remote: self.topic.local,
        }
        .query(b"put", fields)?;
        if problem == 5 {
            let start = incoming
                .payload
                .windows(DICT.len())
                .position(|w| w == DICT)
                .unwrap();
            incoming.payload[start..start + DICT.len()].copy_from_slice(b"d1:bi2e1:ai1ee");
        }
        let mut packets = self.topic.receive(&incoming.payload, sender)?.into_iter();
        let reply = packets.next().expect("one acknowledgement");
        assert_eq!(reply.to, sender);
        let header = Body(&reply.payload);
        assert_eq!(header.hash(b"c")?, self.topic.target);
        assert_eq!(header.bytes(b"t")?, b"original");
        let status = match header.fields()?.get(b"e".as_slice()) {
            Some(Value::List(parts)) => match parts[0] {
                Value::Int(code) => code,
                _ => panic!("missing error code"),
            },
            None => {
                assert_eq!(header.bytes(b"y")?, b"r");
                0
            }
            _ => panic!("invalid error"),
        };
        let mut contacts = HashSet::new();
        for probe in packets {
            let (
                tid,
                Message::Query {
                    method: b"get",
                    arguments,
                    ..
                },
            ) = Message::parse(&probe.payload)?
            else {
                panic!("expected GET")
            };
            assert_eq!(arguments.hash(b"target")?, self.topic.target);
            assert_eq!(arguments.number(b"seq")?, Some(seq));
            assert_eq!(Body(&probe.payload).hash(b"c")?, self.topic.target);
            let peer = self
                .topic
                .routes
                .contacts()
                .into_iter()
                .find(|(_, addr)| *addr == probe.to)
                .unwrap()
                .0;
            let reply = Header {
                topic: self.topic.target,
                transaction: tid,
                local: peer,
                remote: self.topic.local,
            };
            let own_token = peer.to_vec();
            let granted = reply.reply(Fields::from([(
                b"token".to_vec(),
                Value::Bytes(own_token.clone()),
            )]))?;
            let writes = self.topic.receive(&granted.payload, probe.to)?;
            for write in writes {
                assert_eq!(probe.to, write.to);
                assert!(contacts.insert(write.to));
                assert_eq!(Body(&write.payload).hash(b"c")?, self.topic.target);
                let (
                    write_tid,
                    Message::Query {
                        method: b"put",
                        arguments,
                        ..
                    },
                ) = Message::parse(&write.payload)?
                else {
                    panic!("expected PUT")
                };
                assert_ne!(write_tid, b"original");
                assert_eq!(arguments.hash(b"id")?, *self.topic.id);
                assert_eq!(arguments.bytes(b"token")?, own_token);
                assert!(arguments.number(b"cas")?.is_none());
                assert_eq!(MutableItem::from_put(arguments.0)?, item);
                let ack = Header {
                    transaction: write_tid,
                    ..reply
                }
                .reply(Fields::new())?;
                assert!(self.topic.receive(&ack.payload, write.to)?.is_empty());
            }
        }
        assert!(self.topic.pending.is_empty());
        Ok((status, contacts.len()))
    }
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0050() -> Result<()> {
    for first in [false, true] {
        let salts = [b"a", b"b"];
        let mut topics = [
            Participant::following(salts[0])?,
            Participant::following(salts[1])?,
        ];
        let mut trace = vec![json!({"state":{"a":topics[0].sequence(),"b":topics[1].sequence()}})];
        for seq in 0..=2 {
            for second in [first, !first] {
                let index = usize::from(second);
                // Last malformed attempt is a CAS miss (ignored on initial put).
                for problem in [1, 2, 3, 5, 4, 0, 0] {
                    let salt = salts[if problem == 3 { 1 - index } else { index }];
                    let (reply, contacts) = topics[index].put(salt, seq, problem)?;
                    trace.push(json!({"action":"put","args":[second,seq,problem],"state":{"a":topics[0].sequence(),"b":topics[1].sequence(),"reply":reply,"contacts":contacts}}));
                }
            }
        }
        let (reply, contacts) = topics[0].put(salts[0], 0, 0)?;
        trace.push(json!({"action":"put","args":[false,0,0],"state":{"a":topics[0].sequence(),"b":topics[1].sequence(),"reply":reply,"contacts":contacts}}));
        conformance::trace(50, trace);
    }
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0050_routing() {
    let own = [0; 20].into();
    let mut routes = RoutingTable::for_topic(own);
    let mut trace = vec![json!({"state":{"returned":routes.referrals(&own).len()}})];
    for (seen, n) in (0x80u8..0x88)
        .chain(0x40..0x48)
        .chain(0x20..0x28)
        .chain(0x90..0x95)
        .enumerate()
    {
        routes.apply(RoutingEvent::NodeResponded {
            id: [n; 20].into(),
            addr: ([127, 0, 0, 1], 7000 + u16::from(n)).into(),
        });
        let mut totals = [0; 3];
        for (id, _) in routes.contacts() {
            totals[id.leading_zeros().min(2) as usize] += 1;
        }
        trace.push(json!({"action":"contact","args":[],"state":{"seen":seen+1,"high":totals[0],"mid":totals[1],"low":totals[2],"returned":routes.referrals(&own).len()}}));
    }
    conformance::trace_model("bep_0050_routing", 50, trace);
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0050_read() -> Result<()> {
    let mut participant = Participant::following(b"news")?;
    let peer = "127.0.0.1:7001".parse()?;
    let mut trace = vec![json!({"state":{"stored":participant.sequence()}})];
    for publish in [false, true] {
        if publish {
            participant
                .topic
                .install(MutableItem::sign(&[3; 32], b"news", 1, DICT)?, None)?;
            trace.push(
                json!({"action":"publish","args":[],"state":{"stored":participant.sequence()}}),
            );
        }
        for since in -1..=2 {
            let mut fields = Fields::from([(
                b"target".to_vec(),
                Value::Bytes(participant.topic.target.to_vec()),
            )]);
            if since >= 0 {
                fields.insert(b"seq".to_vec(), Value::Int(since));
            }
            let query = Header {
                local: [1; 20].into(),
                remote: participant.topic.local,
                topic: participant.topic.target,
                transaction: b"read",
            }
            .query(b"get", fields)?;
            let packets = participant.topic.receive(&query.payload, peer)?;
            assert_eq!(packets.len(), 1);
            let (tid, Message::Response(body)) = Message::parse(&packets[0].payload)? else {
                panic!("expected response")
            };
            assert_eq!(tid, b"read");
            assert_eq!(
                Body(&packets[0].payload).hash(b"c")?,
                participant.topic.target
            );
            let authorized = participant
                .topic
                .tokens
                .validate_token(body.bytes(b"token")?, &peer);
            let fresh = participant.topic.owner.from_reply(body.0)?.is_some();
            trace.push(json!({"action":"get","args":[since],"state":{"stored":participant.sequence(),"sequence":body.number(b"seq")?.unwrap_or(-1),"fresh":fresh,"authorized":authorized}}));
        }
    }
    conformance::trace_model("bep_0050_read", 50, trace);
    Ok(())
}

#[test]
fn a_put_that_cannot_be_relayed_does_not_displace_the_stored_value() -> Result<()> {
    let mut subscriber = Participant::following(b"news")?;
    let prior = MutableItem::sign(&[3; 32], b"news", 1, DICT)?;
    subscriber.topic.install(prior.clone(), None)?;
    // BEP 32 permits receiving a larger packet than can be sent. This is
    // exactly 1,000 encoded bytes, a valid BEP 44 item on its own.
    let value = [b"996:".as_slice(), &[42; 996]].concat();
    let item = MutableItem::sign(&[3; 32], b"news", 2, &value)?;
    let source = "127.0.0.1:7001".parse()?;
    let mut args = item.put_fields(&subscriber.topic.tokens.generate_token(&source), None)?;
    args.insert(b"id".to_vec(), Value::Bytes(vec![1; 20]));
    let packet = serde_bencode::to_bytes(&Value::Dict(Fields::from([
        (b"t".to_vec(), Value::Bytes(b"put".to_vec())),
        (b"y".to_vec(), Value::Bytes(b"q".to_vec())),
        (b"q".to_vec(), Value::Bytes(b"put".to_vec())),
        (b"c".to_vec(), Value::Bytes(item.target().to_vec())),
        (b"a".to_vec(), Value::Dict(args)),
    ])))?;
    assert!((1025..=1500).contains(&packet.len()));
    let replies = subscriber.topic.receive(&packet, source)?;
    assert_eq!(replies.len(), 1);
    assert!(replies[0].payload.len() <= 1024);
    let response = Body(&replies[0].payload).fields()?;
    let Value::List(error) = &response[b"e".as_slice()] else {
        panic!("missing rejection")
    };
    assert_eq!(error[0], Value::Int(205));
    assert_eq!(subscriber.watch.borrow().as_ref(), Some(&prior));
    Ok(())
}
