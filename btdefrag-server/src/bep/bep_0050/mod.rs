//! BEP 50. Each subscribed mutable target owns an independent KRPC
//! overlay. Bootstrap uses ordinary BEP 5, but tagged traffic never does.
use super::{
    bep_0005::{
        node::AnnounceTokens,
        node_id::NodeId,
        routing::{RoutingEvent, RoutingTable},
        rpc::ERR_METHOD_UNKNOWN,
    },
    bep_0032::Want,
    bep_0044::{MutableItem, MutableTarget, Rejection},
};
use anyhow::{Result, ensure};
use serde_bencode::value::Value;
use std::{collections::HashMap, net::SocketAddr};
use tokio::{sync::watch, time::Instant};
use transactions::Request;
use wire::{Body, Datagram, Fields, Header, Message};

mod subscription;
mod transactions;
mod wire;
pub(crate) use subscription::{Overlays, Subscription};
pub(crate) use wire::Datagram as TopicDatagram;

type Target = [u8; 20];

struct Topic {
    owner: MutableTarget,
    target: Target,
    id: NodeId,
    local: SocketAddr,
    routes: RoutingTable,
    pending: HashMap<[u8; 4], Request>,
    tokens: AnnounceTokens,
    observers: Vec<watch::Sender<Option<MutableItem>>>,
    latest: Option<MutableItem>,
    published: Option<Instant>,
    renew_at: Instant,
}

impl Topic {
    fn new(owner: MutableTarget, local: SocketAddr, id: NodeId) -> Self {
        Self {
            target: owner.target(),
            owner,
            local,
            id,
            routes: RoutingTable::for_topic(id),
            pending: HashMap::new(),
            tokens: AnnounceTokens::new(),
            observers: Vec::new(),
            latest: None,
            published: None,
            renew_at: Instant::now(),
        }
    }

    /// Validate a new revision completely before changing any observable state.
    /// A reply or relay that cannot fit a BEP 32 datagram may not strand a
    /// previously usable revision.
    fn install(&mut self, item: MutableItem, cas: Option<i64>) -> Result<()> {
        ensure!(item.target() == self.target, Rejection::Invalid);
        if let Some(stored) = &self.latest {
            ensure!(
                cas.is_none_or(|seq| seq == stored.sequence()),
                Rejection::Compare
            );
            ensure!(item.sequence() > stored.sequence(), Rejection::Stale);
        }
        let header = Header {
            local: self.id,
            remote: self.local,
            topic: self.target,
            transaction: &[0; 4],
        };
        header
            .query(b"put", item.put_fields(&[0; 20], None)?)
            .map_err(|_| Rejection::Large)?;
        self.latest = Some(item);
        self.notify();
        Ok(())
    }

    fn receive(&mut self, data: &[u8], remote: SocketAddr) -> Result<Vec<Datagram>> {
        let (transaction, message) = Message::parse(data)?;
        let header = Header {
            local: self.id,
            remote,
            topic: self.target,
            transaction,
        };
        match message {
            Message::Error => {
                self.failed(transaction, remote);
                Ok(Vec::new())
            }
            Message::Response(body) => self.response(transaction, remote, body),
            Message::Query {
                method,
                arguments,
                readonly,
            } => {
                if !matches!(method, b"get" | b"put" | b"ping" | b"find_node") {
                    return Ok(vec![
                        header.error(ERR_METHOD_UNKNOWN, "Not a topic method")?,
                    ]);
                }
                match self.answer(header, method, arguments, readonly) {
                    Ok(effects) => Ok(effects),
                    Err(e) => {
                        let why = e
                            .downcast_ref::<Rejection>()
                            .copied()
                            .unwrap_or(Rejection::Invalid);
                        Ok(vec![header.error(why as i64, &why.to_string())?])
                    }
                }
            }
        }
    }

    fn answer(
        &mut self,
        header: Header<'_>,
        method: &[u8],
        args: Body<'_>,
        readonly: bool,
    ) -> Result<Vec<Datagram>> {
        let id = NodeId::from(args.hash(b"id")?);
        let addr = header.remote;
        self.tokens.maybe_rotate();
        let mut result = Fields::new();
        let mut update = None;
        match method {
            b"get" | b"find_node" => {
                let target = args.hash(b"target")?;
                if method == b"get" {
                    ensure!(target == self.target, Rejection::Invalid);
                    let since = args.number(b"seq")?;
                    ensure!(since.is_none_or(|seq| seq >= 0), Rejection::Invalid);
                    if let Some(latest) = &self.latest {
                        result = latest.reply_fields(since)?;
                    }
                    result.insert(
                        b"token".to_vec(),
                        Value::Bytes(self.tokens.generate_token(&addr)),
                    );
                }
                let want = Want::try_from(args.fields()?.get(b"want".as_slice()))?;
                want.referrals(addr, |v6| {
                    if v6 == self.local.is_ipv6() {
                        self.routes.referrals(&target.into())
                    } else {
                        Vec::new()
                    }
                })
                .insert(&mut result);
            }
            b"put" => {
                ensure!(
                    self.tokens.validate_token(args.bytes(b"token")?, &addr),
                    Rejection::Invalid
                );
                let cas = args.number(b"cas")?;
                ensure!(cas.is_none_or(|seq| seq >= 0), Rejection::Invalid);
                update = Some((MutableItem::from_put(args.0)?, cas));
            }
            b"ping" => {}
            _ => unreachable!(),
        }
        let mut effects = vec![header.reply(result).map_err(|_| Rejection::Large)?];
        if let Some((item, cas)) = update {
            self.install(item, cas)?;
        }
        if !readonly {
            self.routes.apply(RoutingEvent::NodeQueried { id, addr });
            if !self.routes.knows(id, addr)
                && let Some(probe) = self.probe(addr, Some(id), 0)
            {
                effects.push(probe)
            }
        }
        if method == b"put" {
            effects.extend(self.forward());
        }
        Ok(effects)
    }
}

#[cfg(test)]
mod scope;

#[cfg(test)]
mod replay;

#[cfg(test)]
mod loopback;
