//! Replay observed storage and lookup behavior against the independent
//! finite models. The caller supplies the operation, never the next state.
use super::*;
use crate::bep::{
    bep_0005::node_id::NodeId,
    conformance::{trace, trace_model},
};
use serde_bencode::value::Value;
use serde_json::json;
use tokio::time::{Duration, advance};

pub(super) struct InvalidProposal(pub(super) i64);

impl InvalidProposal {
    pub(super) fn arguments(&self, token: &[u8]) -> Result<Vec<u8>> {
        let mut fields = Fields::new();
        let value = match self.0 {
            1 => b"d1:zi1e1:ai2ee".to_vec(),
            2 => format!("997:{}", "v".repeat(997)).into_bytes(),
            _ => {
                let item = MutableItem::sign(&[9; 32], b"slot", 2, b"i1e")?;
                fields = item.put_fields(token, None)?;
                fields.remove(b"v".as_slice());
                if self.0 == 3 {
                    fields.insert(b"sig".to_vec(), Value::Bytes(vec![0; 64]));
                }
                if self.0 == 4 {
                    fields.insert(b"salt".to_vec(), Value::Bytes(vec![0; 65]));
                }
                item.as_ref().to_vec()
            }
        };
        fields.insert(
            b"id".to_vec(),
            Value::Bytes(b"01234567890123456789".to_vec()),
        );
        fields.insert(
            b"token".to_vec(),
            Value::Bytes(if self.0 == 0 {
                Vec::new()
            } else {
                token.to_vec()
            }),
        );
        let mut args = serde_bencode::to_bytes(&Value::Dict(fields))?;
        args.pop();
        args.extend(b"1:v");
        args.extend(value);
        args.push(b'e');
        Ok(args)
    }
}

enum Step {
    Put(i64, bool, i64),
    Invalid(i64),
    Get(i64),
    Hour,
}

struct Slot {
    store: ItemStore,
    owner: MutableTarget,
}

impl Slot {
    fn snapshot(&self, since: Option<i64>) -> Result<(i64, i64)> {
        let content = self.store.resolve(&self.owner.target(), since);
        let seq = content.seq().unwrap_or(-1);
        if !content.present() {
            return Ok((seq, -1));
        }
        let Item::Mutable(item) = content.authenticate(Some(&self.owner))? else {
            anyhow::bail!("unexpected immutable")
        };
        Ok((seq, Bencoded::new(item.as_ref()).integer()?))
    }

    fn store(&mut self, data: &Content, token: bool) -> i64 {
        match self
            .store
            .apply(std::net::Ipv4Addr::LOCALHOST.into(), data, token, |_| true)
        {
            Ok(()) => 0,
            Err(error) => error
                .downcast_ref::<Rejection>()
                .copied()
                .unwrap_or(Rejection::Invalid) as i64,
        }
    }

    async fn perform(&mut self, step: Step) -> Result<serde_json::Value> {
        let (action, args, code, returned) = match step {
            Step::Put(seq, bit, cas) => {
                let item =
                    MutableItem::sign(&[9; 32], b"slot", seq, if bit { b"i1e" } else { b"i0e" })?;
                let content = Item::Mutable(item).proposal((cas >= 0).then_some(cas));
                (
                    "put",
                    json!([seq, bit, cas]),
                    self.store(&content, true),
                    -1,
                )
            }
            Step::Invalid(kind) => {
                let bytes = InvalidProposal(kind).arguments(b"token")?;
                (
                    "invalid",
                    json!([kind]),
                    self.store(&Content::parse(&bytes)?, kind != 0),
                    -1,
                )
            }
            Step::Get(since) => {
                let (seq, value) = self.snapshot((since >= 0).then_some(since))?;
                assert_eq!(seq, self.snapshot(None)?.0);
                ("get", json!([since]), 0, value)
            }
            Step::Hour => {
                advance(Duration::from_secs(3600)).await;
                self.store.expire();
                ("tick", json!([]), 0, -1)
            }
        };
        let (sequence, payload) = self.snapshot(None)?;
        let mut state = json!({"sequence":sequence,"payload":payload});
        if action != "tick" {
            state["status"] = json!(code);
        }
        if action == "get" {
            state["returned"] = json!(returned);
        }
        Ok(json!({"action":action,"args":args,"state":state}))
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "requires spock"]
async fn spock_bep_0044() -> Result<()> {
    use Step::*;
    let mut slot = Slot {
        store: ItemStore::default(),
        owner: MutableItem::sign(&[9; 32], b"slot", 0, b"i0e")?.owner,
    };
    let (sequence, payload) = slot.snapshot(None)?;
    let mut log = vec![json!({"state":{"sequence":sequence,"payload":payload}})];
    for op in [
        Get(-1),
        Put(0, false, 2),
        Get(0),
        Hour,
        Put(0, true, -1),
        Invalid(0),
        Invalid(1),
        Invalid(2),
        Invalid(3),
        Invalid(4),
        Hour,
        Get(-1),
        Put(1, true, -1),
        Get(0),
        Get(1),
        Hour,
        Put(1, true, 1),
        Hour,
        Get(-1),
        Put(2, false, 0),
        Put(0, false, -1),
        Put(2, false, 1),
        Get(1),
        Get(2),
        Hour,
        Hour,
        Get(1),
    ] {
        log.push(slot.perform(op).await?);
    }
    trace(44, log);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0044_reader() -> Result<()> {
    let owner = MutableItem::sign(&[7; 32], b"channel", 0, b"i1e")?.owner;
    let mut reader = Discovery::new(Request::Mutable(owner, None));
    let mut log =
        vec![json!({"state":{"best":reader.latest().and_then(|item|item.seq()).unwrap_or(-1)}})];
    for (seq, kind) in [
        (2, 1),
        (2, 2),
        (2, 3),
        (2, 4),
        (0, 0),
        (1, 0),
        (0, 0),
        (2, 1),
        (2, 4),
        (2, 0),
        (1, 0),
    ] {
        let seed = if kind == 1 { [4; 32] } else { [7; 32] };
        let salt = if kind == 2 {
            b"wrong".as_slice()
        } else {
            b"channel"
        };
        let item = MutableItem::sign(&seed, salt, seq, b"i1e")?;
        let mut fields = item.reply_fields((kind == 4).then_some(seq))?;
        if kind == 3 {
            fields.insert(b"sig".to_vec(), Value::Bytes(vec![0; 64]));
        }
        let bytes = serde_bencode::to_bytes(&Value::Dict(fields))?;
        let data = Content::parse(&bytes)?;
        let valid = reader.observe(NodeId::from([3; 20]), true, &data).is_ok();
        let best = reader.latest().and_then(|item| item.seq()).unwrap_or(-1);
        log.push(json!({"action":"response","args":[seq,kind],"state":{"best":best,"good":valid && data.present(),"reported":data.seq()}}));
    }
    trace_model("bep_0044_reader", 44, log);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0044_renewal() -> Result<()> {
    let current = Item::Mutable(MutableItem::sign(&[3; 32], b"", 2, b"i2e")?);
    let old = Item::Mutable(MutableItem::sign(&[3; 32], b"", 1, b"i1e")?);
    let search = || {
        Discovery::new(Request::Publish {
            item: current.clone(),
            cas: None,
            renew: true,
        })
    };
    let closest = || (0..8).map(|n| NodeId::from([n; 20]));
    let mut log = vec![json!({"state":{"skip":search().redundant(closest())}})];
    for nearest in 0..=8 {
        for extra in 0..=2 {
            let mut lookup = search();
            for i in 0..10 {
                let data = if i < nearest || (8..8 + extra).contains(&i) {
                    &current
                } else {
                    &old
                };
                let reply = data.reply((i % 2 == 0).then_some(2));
                lookup.observe(NodeId::from([i; 20]), true, &reply)?;
                lookup.observe(NodeId::from([i; 20]), true, &reply)?;
            }
            lookup.observe(NodeId::from([77; 20]), false, &current.reply(None))?;
            log.push(json!({"action":"observed","args":[nearest,extra],"state":{"skip":lookup.redundant(closest())}}));
        }
    }
    trace_model("bep_0044_renewal", 44, log);
    Ok(())
}
