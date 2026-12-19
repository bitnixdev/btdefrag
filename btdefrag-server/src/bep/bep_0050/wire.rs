//! Preserve exact signed values for BEP 44. BEP 50 owns the tagged
//! envelope, including errors, the transaction and the packet budget.
use super::Target;
use crate::bep::{
    bep_0003::bencode::Bencoded,
    bep_0005::{
        node_id::NodeId,
        rpc::{CLIENT_VERSION, CompactPeerInfo},
    },
    bep_0032::MAX_PAYLOAD,
};
use crate::protocol::datagram::Datagrams;
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;
use std::{collections::HashMap, net::SocketAddr};

pub(super) type Fields = HashMap<Vec<u8>, Value>;

#[derive(Clone, Copy)]
pub(super) struct Body<'a>(pub &'a [u8]);

impl<'a> Body<'a> {
    fn field(self, key: &[u8]) -> Result<Option<Bencoded<'a>>> {
        Ok(Bencoded::new(self.0)
            .dictionary_value(key)?
            .map(Bencoded::new))
    }
    pub fn bytes(self, key: &[u8]) -> Result<&'a [u8]> {
        self.field(key)?
            .context("missing KRPC field")?
            .byte_string()
    }
    pub fn hash(self, key: &[u8]) -> Result<Target> {
        Ok(self.bytes(key)?.try_into()?)
    }
    pub fn number(self, key: &[u8]) -> Result<Option<i64>> {
        self.field(key)?.map(Bencoded::integer).transpose()
    }
    pub fn fields(self) -> Result<Fields> {
        let Value::Dict(fields) = serde_bencode::from_bytes(self.0)? else {
            bail!("expected KRPC dictionary")
        };
        Ok(fields)
    }
}

pub(super) enum Message<'a> {
    Query {
        method: &'a [u8],
        arguments: Body<'a>,
        readonly: bool,
    },
    Response(Body<'a>),
    Error,
}

impl<'a> Message<'a> {
    pub fn parse(data: &'a [u8]) -> Result<(&'a [u8], Self)> {
        let envelope = Bencoded::new(data);
        envelope.validate()?;
        let body = Body(data);
        let tid = body.bytes(b"t")?;
        let message = match body.bytes(b"y")? {
            b"q" => Self::Query {
                method: body.bytes(b"q")?,
                arguments: Body(
                    envelope
                        .dictionary_value(b"a")?
                        .context("missing arguments")?,
                ),
                readonly: envelope.dictionary_value(b"ro")? == Some(b"i1e"),
            },
            b"r" => Self::Response(Body(
                envelope.dictionary_value(b"r")?.context("missing result")?,
            )),
            b"e" => {
                let failure = envelope.dictionary_value(b"e")?.context("missing error")?;
                let Value::List(parts) = serde_bencode::from_bytes(failure)? else {
                    bail!("invalid error")
                };
                ensure!(
                    matches!(parts.as_slice(), [Value::Int(_), Value::Bytes(_), ..]),
                    "invalid KRPC error"
                );
                Self::Error
            }
            _ => bail!("unsupported KRPC type"),
        };
        Ok((tid, message))
    }
}

/// An owned datagram never exceeds the UDP budget, even after adding c.
pub(crate) struct Datagram {
    pub(super) to: SocketAddr,
    pub(super) payload: Vec<u8>,
}

impl Datagram {
    pub(crate) async fn send(self, socket: &Datagrams) -> std::io::Result<()> {
        socket.send_to(&self.payload, self.to).await?;
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) struct Header<'a> {
    pub topic: Target,
    pub transaction: &'a [u8],
    pub local: NodeId,
    pub remote: SocketAddr,
}

impl Header<'_> {
    fn envelope(self, kind: &[u8]) -> Fields {
        Fields::from([
            (b"c".to_vec(), Value::Bytes(self.topic.to_vec())),
            (b"t".to_vec(), Value::Bytes(self.transaction.to_vec())),
            (b"y".to_vec(), Value::Bytes(kind.to_vec())),
            (b"v".to_vec(), Value::Bytes(CLIENT_VERSION.to_vec())),
        ])
    }

    pub fn query(self, name: &[u8], mut args: Fields) -> Result<Datagram> {
        let mut packet = self.envelope(b"q");
        packet.insert(b"q".to_vec(), Value::Bytes(name.to_vec()));
        args.insert(b"id".to_vec(), Value::Bytes(self.local.to_vec()));
        packet.insert(b"a".to_vec(), Value::Dict(args));
        self.pack(packet)
    }

    pub fn reply(self, mut result: Fields) -> Result<Datagram> {
        let mut packet = self.envelope(b"r");
        result.insert(b"id".to_vec(), Value::Bytes(self.local.to_vec()));
        packet.insert(b"r".to_vec(), Value::Dict(result));
        self.pack(packet)
    }

    pub fn error(self, code: i64, reason: &str) -> Result<Datagram> {
        let mut packet = self.envelope(b"e");
        packet.insert(
            b"e".to_vec(),
            Value::List(vec![
                Value::Int(code),
                Value::Bytes(reason.as_bytes().to_vec()),
            ]),
        );
        self.pack(packet)
    }

    fn pack(self, mut packet: Fields) -> Result<Datagram> {
        if !packet.contains_key(b"q".as_slice()) {
            packet.insert(
                b"ip".to_vec(),
                Value::Bytes(CompactPeerInfo { addr: self.remote }.encode()),
            );
        }
        // A topic has one family and K=1. Preserve its sole contact
        // before spending space on an empty cross-family list or version.
        let (empty, local) = if self.remote.is_ipv6() {
            (b"nodes".as_slice(), b"nodes6".as_slice())
        } else {
            (b"nodes6".as_slice(), b"nodes".as_slice())
        };
        let mut envelope = Value::Dict(packet);
        for optional in [empty, b"v", local, b"ip", b""] {
            let payload = serde_bencode::to_bytes(&envelope)?;
            if payload.len() <= MAX_PAYLOAD {
                return Ok(Datagram {
                    to: self.remote,
                    payload,
                });
            }
            let Value::Dict(packet) = &mut envelope else {
                unreachable!()
            };
            if optional.starts_with(b"nodes") {
                if let Some(Value::Dict(reply)) = packet.get_mut(b"r".as_slice()) {
                    reply.remove(optional);
                }
            } else {
                packet.remove(optional);
            }
        }
        bail!("topic datagram exceeds BEP 32 limit")
    }
}
